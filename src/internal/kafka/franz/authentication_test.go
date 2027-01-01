package franz

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/jcmturner/gokrb5/v8/keytab"
	"github.com/pagrus7/kaferry/src/internal/config"
	core "github.com/pagrus7/kaferry/src/internal/copy"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/oauth"
)

func configuredMechanism(t *testing.T, values map[string]string) sasl.Mechanism {
	t.Helper()
	values["security.protocol"] = "SASL_SSL"
	s, err := parseSettings(testPlan(t, values).Source.Properties)
	require.NoError(t, err)
	options, err := s.commonOptions()
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	client, err := kgo.NewClient(append(options, kgo.WithContext(ctx))...)
	require.NoError(t, err)
	t.Cleanup(client.Close)
	mechanisms := client.OptValue(kgo.SASL).([]sasl.Mechanism)
	require.Len(t, mechanisms, 1)
	require.Equal(t, values["sasl.mechanism"], mechanisms[0].Name())
	return mechanisms[0]
}

func TestOAuthClientCredentialsReuseAndRenewTokens(t *testing.T) {
	// Given an HTTPS issuer and OAuth client credentials, with a first token near expiration.
	var calls atomic.Int32
	requests := make(chan string, 4)
	issuer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, password, _ := r.BasicAuth()
		_ = r.ParseForm()
		requests <- user + ":" + password + ":" + r.Form.Get("grant_type") + ":" + r.Form.Get("scope")
		n := calls.Add(1)
		expiry := 3600
		if n == 1 {
			expiry = 5
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"token-%d","token_type":"Bearer","expires_in":%d}`, n, expiry)
	}))
	t.Cleanup(issuer.Close)
	ca := writeFixture(t, t.TempDir(), "issuer.pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: issuer.Certificate().Raw}))
	mechanism := configuredMechanism(t, map[string]string{
		"sasl.mechanism": "OAUTHBEARER", "sasl.oauthbearer.token.endpoint.url": issuer.URL,
		"sasl.oauthbearer.client.id": "private-client", "sasl.oauthbearer.client.secret": "private-secret",
		"sasl.oauthbearer.scope": "kafka.read kafka.write", "sasl.oauthbearer.ssl.ca.location": ca,
	})
	// When new broker sessions authenticate, then renew the token near expiry and reuse its replacement.
	for _, want := range []string{"token-1", "token-2", "token-2"} {
		session, first, err := mechanism.Authenticate(t.Context(), "broker:9093")
		require.NoError(t, err)
		require.Contains(t, string(first), "auth=Bearer "+want+"\x01")
		done, _, err := session.Challenge(nil)
		require.NoError(t, err)
		require.True(t, done)
	}
	require.EqualValues(t, 2, calls.Load())
	for range 2 {
		require.Equal(t, "private-client:private-secret:client_credentials:kafka.read kafka.write", <-requests)
	}
}

//kaferry:guarantee security
func TestOAuthIssuerFailuresAndCancellationStayRedacted(t *testing.T) {
	for _, response := range []string{
		`{"error":"invalid_client","error_description":"private-secret"}`,
		`{"access_token":"private-token","token_type":"MAC"}`,
		`{"access_token":"private-token\u0001injected","token_type":"Bearer"}`,
		`{"token_type":"Bearer"}`,
	} {
		t.Run(response, func(t *testing.T) {
			// Given an issuer response containing secrets or an invalid bearer credential.
			issuer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprint(w, response)
			}))
			defer issuer.Close()
			provider := &oauthCredentials{client: issuer.Client()}
			provider.config.ClientID, provider.config.ClientSecret, provider.config.TokenURL = "private-client", "private-secret", issuer.URL
			mechanism := safeMechanism{Mechanism: oauth.Oauth(provider.authenticate)}
			// When authenticating, then report only the mechanism and preserve cancellation matching.
			_, first, err := mechanism.Authenticate(t.Context(), "host:9093")
			require.EqualError(t, err, "kafka OAUTHBEARER authentication failed")
			require.Nil(t, first)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			_, _, err = mechanism.Authenticate(ctx, "host:9093")
			require.ErrorIs(t, err, context.Canceled)
		})
	}
	t.Run("provider connection refusal is not a broker outage", func(t *testing.T) {
		// Given a credential provider whose private diagnostic wraps a refused connection.
		mechanism := safeMechanism{Mechanism: oauth.Oauth(func(context.Context) (oauth.Auth, error) {
			return oauth.Auth{}, fmt.Errorf("private-token /run/secrets/private-token: %w", syscall.ECONNREFUSED)
		})}
		// When authentication fails, then redact the cause so the source does not mistake it for an unreachable broker.
		_, _, err := mechanism.Authenticate(t.Context(), "host:9093")
		require.EqualError(t, err, "kafka OAUTHBEARER authentication failed")
		require.NotErrorIs(t, err, syscall.ECONNREFUSED)
		require.NotErrorIs(t, transientFailure(err), core.ErrRecoverable)
	})
}

//kaferry:guarantee security
func TestOAuthTokenFileReloadAndChallengeRedaction(t *testing.T) {
	// Given a mounted bearer token file that an external credential agent can replace.
	path := writeFixture(t, t.TempDir(), "private-token", []byte("first-token\n"))
	mechanism := configuredMechanism(t, map[string]string{"sasl.mechanism": "OAUTHBEARER", "sasl.oauthbearer.token.file": path})
	for _, token := range []string{"first-token", "replacement-token"} {
		require.NoError(t, os.WriteFile(path, []byte(token+"\n"), 0600))
		// When a new broker session authenticates, then read the current file instead of a cached startup token.
		session, first, err := mechanism.Authenticate(t.Context(), "host:9093")
		require.NoError(t, err)
		require.Contains(t, string(first), "auth=Bearer "+token+"\x01")
		// When the broker sends an error, then acknowledge it without accepting the login or echoing secrets.
		challenge := []byte(fmt.Sprintf(`{"status":"invalid_token","detail":%q}`, token+" "+path))
		done, reply, err := session.Challenge(challenge)
		require.NoError(t, err)
		require.False(t, done)
		require.Equal(t, []byte{0x01}, reply)
		require.NotContains(t, string(reply), string(challenge))
		require.NotContains(t, string(reply), token)
		require.NotContains(t, string(reply), path)
		// A peer that continues instead of failing must still get a redacted failure.
		done, reply, err = session.Challenge(nil)
		require.EqualError(t, err, "kafka OAUTHBEARER authentication failed")
		require.False(t, done)
		require.Nil(t, reply)
		requireOAuthBrokerRejectionRedacted(t, mechanism, challenge)
	}
	// When rotation leaves an empty, malformed or missing file, then fail without exposing paths or tokens.
	for _, contents := range []string{"", "private-token\x01injected", "private token"} {
		require.NoError(t, os.WriteFile(path, []byte(contents), 0600))
		_, _, err := mechanism.Authenticate(t.Context(), "host:9093")
		require.EqualError(t, err, "kafka OAUTHBEARER authentication failed")
	}
	require.NoError(t, os.Remove(path))
	_, _, err := mechanism.Authenticate(t.Context(), "host:9093")
	require.EqualError(t, err, "kafka OAUTHBEARER authentication failed")
}

func requireOAuthBrokerRejectionRedacted(t *testing.T, mechanism sasl.Mechanism, challenge []byte) {
	t.Helper()
	// Given a broker that sends a private OAuth challenge and then rejects the acknowledgment.
	cluster := kfake.MustCluster(kfake.NumBrokers(1))
	defer cluster.Close()
	cluster.ControlKey(int16(kmsg.SASLHandshake), func(req kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		response := req.ResponseKind().(*kmsg.SASLHandshakeResponse)
		response.SupportedMechanisms = []string{"OAUTHBEARER"}
		return response, nil, true
	})
	var rejected atomic.Int32
	cluster.ControlKey(int16(kmsg.SASLAuthenticate), func(req kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		response := req.ResponseKind().(*kmsg.SASLAuthenticateResponse)
		if string(req.(*kmsg.SASLAuthenticateRequest).SASLAuthBytes) == "\x01" {
			rejected.Add(1)
			message := string(challenge)
			response.ErrorCode, response.ErrorMessage = kerr.SaslAuthenticationFailed.Code, &message
		} else {
			response.SASLAuthBytes = challenge
		}
		return response, nil, true
	})
	client, err := NewClients().Metadata(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.SASL(mechanism))
	require.NoError(t, err)
	defer client.Close()
	// When the broker rejects the login, then return only fixed text while preserving classification.
	_, err = client.Request(componentContext(t), kmsg.NewPtrMetadataRequest())
	require.EqualError(t, err, "kafka OAUTHBEARER authentication failed")
	require.ErrorIs(t, err, kerr.SaslAuthenticationFailed)
	require.Positive(t, rejected.Load(), "the broker must receive 0x01 and send its final rejection")
}

func TestAWSIAMUsesDefaultCredentialsAndSignsBrokerSessions(t *testing.T) {
	// Given isolated AWS environment credentials, without an AWS account or network calls.
	t.Setenv("AWS_ACCESS_KEY_ID", "fixture-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "private-secret-key")
	t.Setenv("AWS_SESSION_TOKEN", "private-session-token")
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "absent"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "absent"))
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	mechanism := configuredMechanism(t, map[string]string{"sasl.mechanism": "AWS_MSK_IAM"})
	// When authenticating to an MSK broker, then sign with the selected temporary credentials and broker region.
	session, first, err := mechanism.Authenticate(t.Context(), "b-1.fixture.kafka.us-east-1.amazonaws.com:9098")
	require.NoError(t, err)
	var signed map[string]string
	require.NoError(t, json.Unmarshal(first, &signed))
	require.Equal(t, "b-1.fixture.kafka.us-east-1.amazonaws.com", signed["host"])
	require.Contains(t, signed["x-amz-credential"], "fixture-access-key/")
	require.Contains(t, signed["x-amz-credential"], "/us-east-1/kafka-cluster/aws4_request")
	require.Equal(t, "private-session-token", signed["x-amz-security-token"])
	require.NotEmpty(t, signed["x-amz-signature"])
	require.NotContains(t, string(first), "private-secret-key")
	done, _, err := session.Challenge([]byte(`{"version":"2020_10_22"}`))
	require.NoError(t, err)
	require.True(t, done)
	_, _, err = mechanism.Authenticate(t.Context(), "b-2.fixture.kafka.us-east-1.amazonaws.com:9098")
	require.NoError(t, err, "reuse the discovered SDK credential provider for another broker")
}

//kaferry:guarantee security
func TestAWSIAMRetrievesRotatingCredentialsAndRedactsProviderErrors(t *testing.T) {
	// Given a credential provider that rotates keys between broker sessions.
	call := 0
	mechanism := awsMechanism(aws.CredentialsProviderFunc(func(ctx context.Context) (aws.Credentials, error) {
		call++
		if call == 3 {
			return aws.Credentials{}, fmt.Errorf("private-credential: %w", context.DeadlineExceeded)
		}
		if call > 3 {
			return aws.Credentials{}, errors.New("private-credential")
		}
		return aws.Credentials{AccessKeyID: fmt.Sprintf("key-%d", call), SecretAccessKey: "private-key"}, nil
	}))
	// When brokers authenticate independently, then each signature uses current credentials.
	for index := 1; index <= 2; index++ {
		_, first, err := mechanism.Authenticate(t.Context(), "b-1.fixture.kafka.us-east-1.amazonaws.com:9098")
		require.NoError(t, err)
		require.Contains(t, string(first), fmt.Sprintf("key-%d/", index))
	}
	_, _, err := mechanism.Authenticate(t.Context(), "broker:9098")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NotContains(t, err.Error(), "private")
	_, _, err = mechanism.Authenticate(t.Context(), "broker:9098")
	require.EqualError(t, err, "kafka AWS_MSK_IAM authentication failed")
}

func TestAWSIAMRenewsExpiringSDKCredentials(t *testing.T) {
	// Given a container credential endpoint whose first credentials expire within a minute.
	var requests atomic.Int32
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := requests.Add(1)
		lifetime := time.Hour
		if n == 1 {
			lifetime = 30 * time.Second
		}
		_ = json.NewEncoder(w).Encode(map[string]string{
			"AccessKeyId": fmt.Sprintf("key-%d", n), "SecretAccessKey": "private-key", "Token": "private-token",
			"Expiration": time.Now().Add(lifetime).UTC().Format(time.RFC3339),
		})
	}))
	t.Cleanup(endpoint.Close)
	for _, name := range []string{
		"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE",
		"AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
		"AWS_CONTAINER_AUTHORIZATION_TOKEN", "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
	} {
		t.Setenv(name, "")
	}
	t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", endpoint.URL)
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "absent"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "absent"))
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	mechanism := configuredMechanism(t, map[string]string{"sasl.mechanism": "AWS_MSK_IAM"})
	// When brokers authenticate repeatedly, then renew the expiring credentials once and reuse the replacement.
	for _, key := range []string{"key-1/", "key-2/", "key-2/"} {
		requireSigningKey(t, mechanism, key)
	}
	require.Equal(t, int32(2), requests.Load(), "credential requests: one initial and one renewal")
}

// processCredentials selects a profile whose helper records each run. Its first
// credentials last for the given time and its second run starts with a command.
func processCredentials(t *testing.T, first time.Duration, secondRun string) string {
	t.Helper()
	directory := t.TempDir()
	for run, lifetime := range []time.Duration{first, time.Hour, time.Hour} {
		response, err := json.Marshal(map[string]any{
			"Version": 1, "AccessKeyId": fmt.Sprintf("key-%d", run+1), "SecretAccessKey": "private-key",
			"SessionToken": "private-token", "Expiration": time.Now().Add(lifetime).UTC().Format(time.RFC3339),
		})
		require.NoError(t, err)
		writeFixture(t, directory, fmt.Sprintf("response-%d", run+1), response)
	}
	helper := writeFixture(t, directory, "helper.sh", []byte(`cd "$(dirname "$0")" && echo run >> runs
run=$(($(wc -l < runs)))
if test $run = 2; then `+secondRun+`; fi
cat response-$run`))
	t.Setenv("AWS_PROFILE", "helper")
	t.Setenv("AWS_CONFIG_FILE", writeFixture(t, directory, "config", []byte("[profile helper]\ncredential_process = sh '"+helper+"'\n")))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(directory, "absent"))
	for _, name := range []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_WEB_IDENTITY_TOKEN_FILE"} {
		t.Setenv(name, "")
	}
	return directory
}

// requireSigningKey authenticates a broker; an empty key means it must fail.
func requireSigningKey(t *testing.T, mechanism sasl.Mechanism, key string) {
	t.Helper()
	_, first, err := mechanism.Authenticate(t.Context(), "b-1.fixture.kafka.us-east-1.amazonaws.com:9098")
	if key == "" {
		require.EqualError(t, err, "kafka AWS_MSK_IAM authentication failed")
		return
	}
	require.NoError(t, err)
	var signed map[string]string
	require.NoError(t, json.Unmarshal(first, &signed))
	require.Contains(t, signed["x-amz-credential"], key)
}

func TestAWSIAMRenewsProcessCredentialsBeforeTheyExpire(t *testing.T) {
	for _, tc := range []struct {
		name, secondRun string
		first           time.Duration
		keys            []string
	}{
		{"helper succeeds", "true", 4 * time.Minute, []string{"key-1/", "key-2/", "key-2/"}},
		{"helper fails once", "exit 1", 4 * time.Minute, []string{"key-1/", "key-1/", "key-3/", "key-3/"}},
		{"helper fails after expiry", "exit 1", -time.Minute, []string{"key-1/", "", "key-3/"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Given a credential_process helper whose first credentials are near or past expiry.
			processCredentials(t, tc.first, tc.secondRun)
			mechanism := defaultAWSMechanism()
			// When brokers authenticate, then renew early, reuse the replacement and keep old credentials only while valid.
			for _, key := range tc.keys {
				requireSigningKey(t, mechanism, key)
			}
		})
	}
}

func TestAWSIAMStuckHelperDoesNotHoldUpValidCredentials(t *testing.T) {
	// Given valid credentials near expiry and a credential_process helper that no longer returns.
	directory := processCredentials(t, 4*time.Minute, "until test -e release; do sleep 0.01; done")
	provider := &awsCredentials{}
	mechanism := awsMechanism(provider)
	requireSigningKey(t, mechanism, "key-1/")
	// When many broker connections authenticate at once, then each uses the valid credentials after one short wait.
	const connections = 8
	started, results := time.Now(), make(chan string, connections)
	for range connections {
		go func() {
			_, first, err := mechanism.Authenticate(t.Context(), "b-1.fixture.kafka.us-east-1.amazonaws.com:9098")
			results <- fmt.Sprint(string(first), err)
		}()
	}
	for range connections {
		result := <-results
		require.Contains(t, result, "key-1/")
		require.Contains(t, result, "<nil>")
	}
	require.Less(t, time.Since(started), 3*awsRenewalWait)
	writeFixture(t, directory, "release", nil)
	_, err := provider.provider.Retrieve(t.Context()) // Let the helper finish before its directory is removed.
	require.NoError(t, err)
}

func TestAWSIAMConfigurationErrorsStayRedacted(t *testing.T) {
	// Given an explicitly selected private profile absent from otherwise valid shared configuration.
	path := writeFixture(t, t.TempDir(), "private-config", []byte("[default]\nregion = us-east-1\n"))
	t.Setenv("AWS_PROFILE", "private-missing-profile")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_CONFIG_FILE", path)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "absent"))
	mechanism := configuredMechanism(t, map[string]string{"sasl.mechanism": "AWS_MSK_IAM"})
	// When the first broker authenticates, then SDK configuration errors do not expose file paths or contents.
	_, _, err := mechanism.Authenticate(t.Context(), "b-1.fixture.kafka.us-east-1.amazonaws.com:9098")
	require.EqualError(t, err, "kafka AWS_MSK_IAM authentication failed")
}

func TestExternalAuthenticationRejectsInconsistentConfiguration(t *testing.T) {
	for _, tc := range []struct{ name, mechanism, property, value, want string }{
		{"OAuth settings with PLAIN", "PLAIN", "sasl.oauthbearer.client.id", "private-client", "requires sasl.mechanism=OAUTHBEARER"},
		{"Kerberos settings with PLAIN", "PLAIN", "sasl.kerberos.principal", "private-user@REALM", "requires sasl.mechanism=GSSAPI"},
		{"username with IAM", "AWS_MSK_IAM", "sasl.username", "private-user", "requires PLAIN or SCRAM authentication"},
		{"OAuth HTTP endpoint", "OAUTHBEARER", "sasl.oauthbearer.token.endpoint.url", "http://private-issuer/token", "requires an HTTPS URL"},
		{"OAuth URL credentials", "OAUTHBEARER", "sasl.oauthbearer.token.endpoint.url", "https://private-user:private-secret@issuer/token", "requires an HTTPS URL"},
		{"OAuth missing credentials", "OAUTHBEARER", "sasl.oauthbearer.client.secret", "", "both are required for OAuth client credentials"},
		{"OAuth mixed providers", "OAUTHBEARER", "sasl.oauthbearer.token.file", "private-token", "cannot be combined with OAuth client credentials settings"},
		{"Kerberos missing realm", "GSSAPI", "sasl.kerberos.principal", "private-user", "requires a principal with a realm"},
		{"Kerberos missing keytab", "GSSAPI", "sasl.kerberos.keytab", "", "keytab, configuration file and service name must not be empty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Given otherwise valid settings with one inconsistent authentication property.
			values := map[string]string{"security.protocol": "SASL_SSL", "sasl.mechanism": tc.mechanism}
			switch tc.mechanism {
			case "PLAIN":
				values["sasl.username"], values["sasl.password"] = "private-user", "private-password"
			case "OAUTHBEARER":
				values["sasl.oauthbearer.token.endpoint.url"] = "https://issuer/token"
				values["sasl.oauthbearer.client.id"], values["sasl.oauthbearer.client.secret"] = "private-client", "private-secret"
			case "GSSAPI":
				values["sasl.kerberos.principal"], values["sasl.kerberos.keytab"] = "private-user@REALM", "private-keytab"
			}
			values[tc.property] = tc.value
			// When parsing without I/O, then reject that specific inconsistency without printing values.
			_, err := parseSettings(testPlan(t, values).Source.Properties)
			require.ErrorContains(t, err, tc.want)
			require.NotContains(t, err.Error(), "private")
		})
	}
}

func TestOAuthRejectsRedirectsWithoutForwardingCredentials(t *testing.T) {
	// Given an HTTPS issuer redirecting its token request to HTTP on the same hostname.
	var received atomic.Int32
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"access_token":"redirected-token","token_type":"Bearer"}`)
	}))
	defer destination.Close()
	issuer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, destination.URL, http.StatusTemporaryRedirect)
	}))
	defer issuer.Close()
	ca := writeFixture(t, t.TempDir(), "issuer.pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: issuer.Certificate().Raw}))
	mechanism := configuredMechanism(t, map[string]string{
		"sasl.mechanism": "OAUTHBEARER", "sasl.oauthbearer.token.endpoint.url": issuer.URL,
		"sasl.oauthbearer.client.id": "private-client", "sasl.oauthbearer.client.secret": "private-secret",
		"sasl.oauthbearer.ssl.ca.location": ca,
	})
	// When authenticating, then stop before sending any request or credentials to HTTP.
	_, first, err := mechanism.Authenticate(t.Context(), "broker:9093")
	require.EqualError(t, err, "kafka OAUTHBEARER authentication failed")
	require.Nil(t, first)
	require.Zero(t, received.Load(), "redirect destination must receive no token request")
}

func TestOAuthTokenRequestHonorsCancellation(t *testing.T) {
	// Given an issuer that has accepted a request but has not returned a token.
	entered := make(chan struct{})
	release := make(chan struct{})
	issuer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		close(entered)
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer issuer.Close()
	defer close(release)
	provider := &oauthCredentials{client: issuer.Client()}
	provider.config.ClientID, provider.config.ClientSecret, provider.config.TokenURL = "private-client", "private-secret", issuer.URL
	// A cancelled caller must not begin a token request, including after waiting for the shared cache.
	cancelled, stop := context.WithCancel(t.Context())
	stop()
	_, err := provider.authenticate(cancelled)
	require.ErrorIs(t, err, context.Canceled)
	mechanism := safeMechanism{Mechanism: oauth.Oauth(provider.authenticate)}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, _, err := mechanism.Authenticate(ctx, "broker:9093")
		result <- err
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("token request did not reach issuer")
	}
	// When the request is cancelled, then authentication exits without waiting for an HTTP timeout.
	cancel()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
		require.NotContains(t, err.Error(), "private")
	case <-time.After(3 * time.Second):
		t.Fatal("authentication ignored cancellation")
	}
}

//kaferry:guarantee security
func TestAuthenticationFilesAreCheckedBeforeOpeningOutput(t *testing.T) {
	directory := t.TempDir()
	invalid := writeFixture(t, directory, "private-file", []byte("private-file-contents"))
	invalidConfig := writeFixture(t, directory, "private-krb5.conf", []byte("[libdefaults]\n udp_preference_limit = private-number\n"))
	noKDC := writeFixture(t, directory, "no-kdc.conf", []byte("[libdefaults]\n dns_lookup_kdc = false\n[realms]\n KAFERRY.TEST = {\n }\n"))
	krbConfig := writeFixture(t, directory, "krb5.conf", []byte("[libdefaults]\n default_realm = KAFERRY.TEST\n dns_lookup_kdc = false\n[realms]\n KAFERRY.TEST = {\n  kdc = 127.0.0.1:1\n }\n"))
	keys := keytab.New()
	require.NoError(t, keys.AddEntry("copier", "KAFERRY.TEST", "private-password", time.Now(), 1, 18))
	keyBytes, err := keys.Marshal()
	require.NoError(t, err)
	keyPath := writeFixture(t, directory, "client.keytab", keyBytes)
	for _, tc := range []struct {
		name, mechanism, property, path string
	}{
		{"missing token", "OAUTHBEARER", "sasl.oauthbearer.token.file", filepath.Join(directory, "private-missing")},
		{"empty token", "OAUTHBEARER", "sasl.oauthbearer.token.file", writeFixture(t, directory, "empty-token", nil)},
		{"missing issuer CA", "OAUTHBEARER", "sasl.oauthbearer.ssl.ca.location", filepath.Join(directory, "private-missing-ca")},
		{"invalid issuer CA", "OAUTHBEARER", "sasl.oauthbearer.ssl.ca.location", invalid},
		{"invalid Kerberos config", "GSSAPI", "sasl.kerberos.config", invalidConfig},
		{"missing realm KDC", "GSSAPI", "sasl.kerberos.config", noKDC},
		{"invalid keytab", "GSSAPI", "sasl.kerberos.keytab", invalid},
		{"missing keytab", "GSSAPI", "sasl.kerberos.keytab", filepath.Join(directory, "private-missing-keytab")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Given malformed or unreadable local authentication files with private paths and contents.
			values := map[string]string{"security.protocol": "SASL_SSL", "sasl.mechanism": tc.mechanism}
			if tc.mechanism == "GSSAPI" {
				values["sasl.kerberos.config"], values["sasl.kerberos.keytab"], values["sasl.kerberos.principal"] = krbConfig, keyPath, "copier@KAFERRY.TEST"
			} else if tc.property != "sasl.oauthbearer.token.file" {
				values["sasl.oauthbearer.token.endpoint.url"], values["sasl.oauthbearer.client.id"], values["sasl.oauthbearer.client.secret"] = "https://issuer/token", "private-client", "private-secret"
			}
			values[tc.property] = tc.path
			// When validating before resource acquisition, then identify the setting without revealing its value.
			checkErr := componentFactory().Validate(testPlan(t, values), config.Defaults("").Worker)
			require.ErrorContains(t, checkErr, tc.property)
			require.NotContains(t, checkErr.Error(), "private")
			require.NotContains(t, checkErr.Error(), directory)
		})
	}
	// Given usable local Kerberos files, when a KDC is unavailable, then redact the principal and network details.
	mechanism := configuredMechanism(t, map[string]string{"sasl.mechanism": "GSSAPI", "sasl.kerberos.principal": "copier@KAFERRY.TEST", "sasl.kerberos.keytab": keyPath, "sasl.kerberos.config": krbConfig})
	_, _, err = mechanism.Authenticate(t.Context(), "broker:9093")
	require.EqualError(t, err, "kafka GSSAPI authentication failed")
}
