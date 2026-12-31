"""Plan, run and tear down the maintainer-only Amazon MSK qualification."""

import argparse
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tarfile
import tempfile
import time
from urllib.request import Request, urlopen

from .runner_command import bootstrap_script, qualification_script
from .sandbox import BROKER, REGION, RUNNER, RUN_TAG, VERSION, template

REPOSITORY = 'pagrus7/kaferry'
FIRST_RELEASE = 'v0.14.0'
PRICE_LIST = ('https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/'
              'AmazonMSK/current/us-east-1/index.json')
VPC_PRICE_LIST = ('https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/'
                  'AmazonVPC/current/us-east-1/index.json')
OFFLINE_IPV4_PRICE = {'usd_per_hour': '0.005', 'published': '2026-12-10', 'region_price_list': VPC_PRICE_LIST}
MSK_RATES = {'serverless_cluster': '0.7500', 'standard_broker': '0.0456',
             'serverless_partition': '0.0015', 'standard_storage_gb_month': '0.1000'}
USAGE_TYPES = dict(zip(MSK_RATES, ('KafkaServerless-ClusterHours', 'Kafka.t3.small',
                                  'KafkaServerless-PartitionHours', 'Kafka.Storage.GP2')))
RUN_ID = re.compile(r'kaferry-msk-[a-z0-9]{8,28}')
MISSING_STACK = re.compile(r'\(ValidationError\).*Stack .* does not exist', re.S)


def now():
    return datetime.now(timezone.utc)


def execute_command(command, **kwargs):
    return subprocess.run(command, check=True, text=True, stdout=subprocess.PIPE, **kwargs).stdout


def aws(service, operation, *args, data=None, missing=None):
    command = ['aws', '--region', REGION, '--no-cli-pager', '--output', 'json', service, operation, *args]
    if data is not None:
        command.extend(('--cli-input-json', json.dumps(data)))
    result = subprocess.run(command, text=True, capture_output=True, timeout=90)
    if result.returncode:
        if missing and re.search(missing, result.stderr):
            return None
        raise RuntimeError(f'{service} {operation}: {result.stderr.strip()}')
    return json.loads(result.stdout) if result.stdout.strip() else {}


def plan(run_id, tag, rates=MSK_RATES, publication='2026-12-07', started=None, *, public_ipv4_price=None):
    minutes = 90
    deadline = (started or now()) + timedelta(minutes=minutes)
    hours = Decimal(minutes) / 60
    price = {key: Decimal(rate) for key, rate in rates.items()}
    base = hours * (price['serverless_cluster'] + 3 * price['standard_broker'])
    partition_hours = int(hours * 24)
    partitions = partition_hours * price['serverless_partition']
    disks = hours * 30 * price['standard_storage_gb_month'] / 730
    allowance = Decimal('0.40')
    ipv4 = hours * Decimal(public_ipv4_price['usd_per_hour']) if public_ipv4_price else Decimal(0)
    return dict(run_id=run_id, release=tag, region=REGION, kafka_version=VERSION,
                resources=dict(serverless_clusters=1, standard_clusters=1, standard_brokers=3,
                               broker_type=BROKER, broker_disk_gib_each=10, broker_azs=3,
                               instances=1, instance_type=RUNNER, root_disk_gib=12,
                               security_groups=2, iam_roles=2, instance_profiles=1,
                               launch_templates=1, stacks=1, expiry_schedules=1,
                               new_nat_gateways=0, new_buckets=0, runner_public_ipv4_addresses=int(bool(public_ipv4_price))),
                estimate=dict(usd=round(float(base + partitions + disks + allowance + ipv4), 2),
                              base_usd=float(base), partition_hours=partition_hours, region_price_list=PRICE_LIST,
                              msk_rates=rates, published=publication,
                              runner_public_ipv4_usd=float(ipv4), runner_public_ipv4_price=public_ipv4_price,
                              runner_storage_traffic_allowance_usd=float(allowance)),
                expiry_trigger_at=deadline.replace(microsecond=0).isoformat(),
                teardown_by=(deadline + timedelta(minutes=1)).replace(microsecond=0).isoformat())


def offer_prices(url, usage_types):
    with urlopen(url, timeout=20) as stream:
        offer = json.load(stream)
    rates = {}
    for key, usage in usage_types.items():
        values = {dimension['pricePerUnit']['USD']
                  for sku, product in offer['products'].items()
                  if product['attributes'].get('usagetype') == 'USE1-' + usage
                  for term in offer['terms']['OnDemand'].get(sku, {}).values()
                  for dimension in term['priceDimensions'].values()}
        if len(values) != 1 or Decimal(next(iter(values))) <= 0:
            raise ValueError(f'expected one nonzero price for {usage}')
        rates[key] = next(iter(values))
    return rates, offer['publicationDate']


def live_prices():
    return offer_prices(PRICE_LIST, USAGE_TYPES)


def live_public_ipv4_price():
    rates, publication = offer_prices(VPC_PRICE_LIST, {'usd_per_hour': 'PublicIPv4:InUseAddress'})
    return dict(rates, published=publication, region_price_list=VPC_PRICE_LIST)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def verify_release(tag):
    archive_name = f'kaferry-{tag}-linux-amd64.tar.gz'
    release_commit = execute_command(['gh', 'api', f'repos/{REPOSITORY}/commits/{tag}', '--jq', '.sha']).strip()
    bundle = 'provenance-linux-amd64.json'
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        execute_command(['gh', 'release', 'download', tag, '--repo', REPOSITORY, '--dir', directory,
                         '--pattern', archive_name, '--pattern', 'SHA256SUMS', '--pattern', bundle])
        archive = root / archive_name
        checksums = dict((name.lstrip('*'), checksum) for checksum, name in
                         (line.split() for line in (root / 'SHA256SUMS').read_text().splitlines()))
        archive_digest = digest(archive)
        if checksums.get(archive_name) != archive_digest:
            raise ValueError('release archive does not match SHA256SUMS')
        execute_command(['gh', 'attestation', 'verify', str(archive), '--repo', REPOSITORY,
                         '--bundle', str(root / bundle), '--source-ref', f'refs/tags/{tag}',
                         '--source-digest', release_commit,
                         '--signer-workflow', REPOSITORY + '/.github/workflows/release.yml'],
                        stderr=subprocess.PIPE)
        with tarfile.open(archive) as package:
            member = package.getmember('kaferry')
            if not member.isfile():
                raise ValueError('release archive lacks a regular kaferry file')
            binary = package.extractfile(member).read()
        if binary[:6] != b'\x7fELF\x02\x01' or binary[18:20] != b'\x3e\x00':
            raise ValueError('release archive is not Linux AMD64')
    return dict(release=tag, release_commit=release_commit, archive_name=archive_name, archive_sha256=archive_digest,
                binary_sha256=hashlib.sha256(binary).hexdigest(), binary_platform='linux-amd64')


def stack_info(run, missing=MISSING_STACK):
    result = aws('cloudformation', 'describe-stacks', '--stack-name', run, missing=missing)
    return result['Stacks'][0] if result else None


def cluster_names(run):
    return {run + '-serverless', run + '-standard'}


def account_check(config):
    if aws('sts', 'get-caller-identity')['Account'] != config['account']:
        raise ValueError('AWS caller account differs from sandbox configuration')


def require_public_runner_route(config, subnet):
    tables = aws('ec2', 'describe-route-tables', '--filters', f"Name=vpc-id,Values={config['vpc']}")['RouteTables']
    subnet_id = subnet['SubnetId']
    associations = [(table, row) for table in tables for row in table.get('Associations', [])]
    explicit = [(table, row) for table, row in associations if row.get('SubnetId') == subnet_id]
    effective = explicit or [(table, row) for table, row in associations if row.get('Main')]
    if len(effective) != 1:
        raise ValueError('could not resolve the runner subnet route table')
    table, association = effective[0]
    if association.get('AssociationState', {}).get('State', 'associated') != 'associated':
        raise ValueError('runner subnet route table association is not ready')
    if not any(route.get('DestinationCidrBlock') == '0.0.0.0/0' and route.get('State') == 'active' and
               route.get('GatewayId', '').startswith('igw-') for route in table.get('Routes', [])):
        raise ValueError('public IPv4 runner subnet requires an active IPv4 default route to an internet gateway')
    mode = subnet.get('BlockPublicAccessStates', {}).get('InternetGatewayBlockMode')
    if mode is None:
        if subnet.get('OwnerId') != config['account']:
            raise ValueError('could not verify VPC Block Public Access for the non-owned runner subnet')
        options = aws('ec2', 'describe-vpc-block-public-access-options').get('VpcBlockPublicAccessOptions', {})
        mode = options.get('InternetGatewayBlockMode')
    if mode == 'off':
        return
    if mode not in ('block-ingress', 'block-bidirectional'):
        raise ValueError('could not verify VPC Block Public Access mode for the runner')
    owner = subnet.get('OwnerId', config['account'])
    ec2_arn = f'arn:aws:ec2:{REGION}:{owner}:'
    subnet_arn = ec2_arn + 'subnet/' + subnet_id
    vpc_arn = ec2_arn + 'vpc/' + config['vpc']
    exclusions = aws('ec2', 'describe-vpc-block-public-access-exclusions', '--filters',
                     f'Name=resource-arn,Values={subnet_arn},{vpc_arn}')['VpcBlockPublicAccessExclusions']
    active = {row['ResourceArn']: row['InternetGatewayExclusionMode'] for row in exclusions
              if row['State'] in ('create-complete', 'update-complete')}
    if active.get(subnet_arn, active.get(vpc_arn)) != 'allow-bidirectional':
        raise ValueError('VPC Block Public Access disallows the runner internet gateway path')


def preflight(config, run, *, runner_public_ipv4=False):
    if stack_info(run):
        raise ValueError('run stack already exists')
    subnets = config['broker_subnets']
    requested = set(subnets) | {config['runner_subnet']}
    rows = {subnet['SubnetId']: subnet for subnet in aws(
        'ec2', 'describe-subnets', '--subnet-ids', *sorted(requested))['Subnets']}
    if (len(subnets) != 3 or len({rows[s]['AvailabilityZoneId'] for s in subnets}) != 3 or
            any(rows[s]['AvailabilityZoneId'] == 'use1-az3' for s in subnets) or
            any(row['VpcId'] != config['vpc'] or row['State'] != 'available' or
                row['AvailableIpAddressCount'] < 4 for row in rows.values())):
        raise ValueError('need three supported broker AZs and available subnets in the same sandbox VPC')
    if runner_public_ipv4:
        require_public_runner_route(config, rows[config['runner_subnet']])
    versions = aws('kafka', 'list-kafka-versions')['KafkaVersions']
    if not any(row['Version'] == VERSION and row['Status'] == 'ACTIVE' for row in versions):
        raise ValueError(f'MSK Kafka {VERSION} is unavailable in {REGION}')
    aws('s3api', 'head-bucket', '--bucket', config['evidence_bucket'], '--expected-bucket-owner', config['account'])
    image = aws('ssm', 'get-parameter', '--name',
                '/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64')['Parameter']['Value']
    ami = aws('ec2', 'describe-images', '--image-ids', image)['Images'][0]
    body = json.dumps(template(config, run, image, ami['RootDeviceName'], runner_public_ipv4=runner_public_ipv4))
    aws('cloudformation', 'validate-template', '--template-body', body)
    return body


def schedule_expiry(config, run, deadline):
    target = dict(Arn='arn:aws:scheduler:::aws-sdk:cloudformation:deleteStack',
                  RoleArn=config['scheduler_role'],
                  Input=json.dumps({'StackName': run}),
                  RetryPolicy=dict(MaximumEventAgeInSeconds=7200, MaximumRetryAttempts=20))
    timestamp = datetime.fromisoformat(deadline).strftime('%Y-%m-%dT%H:%M:%S')
    aws('scheduler', 'create-schedule', data=dict(Name=run, ScheduleExpression=f'at({timestamp})',
        ScheduleExpressionTimezone='UTC', FlexibleTimeWindow={'Mode': 'OFF'}, Target=target,
        ActionAfterCompletion='DELETE'))
    confirmed = aws('scheduler', 'get-schedule', '--name', run)
    if confirmed['State'] != 'ENABLED' or confirmed['Target']['Input'] != target['Input']:
        raise ValueError('independent stack deletion schedule was not confirmed')


def wait_for(check, deadline, interval=10):
    while True:
        outcome = check()
        if outcome is not None:
            return outcome
        remaining = (deadline - now()).total_seconds()
        if remaining <= 0:
            raise TimeoutError('operation exceeded its deadline')
        time.sleep(min(remaining, interval))


def stack_ready(stack_id):
    stack = stack_info(stack_id)
    if stack and stack['StackStatus'] == 'CREATE_COMPLETE':
        return {row['OutputKey']: row['OutputValue'] for row in stack['Outputs']}
    if not stack or stack['StackStatus'] != 'CREATE_IN_PROGRESS':
        state = stack['StackStatus'] if stack else 'missing'
        raise RuntimeError(f'stack did not provision: {state}')
    return None


def online_runner(stack_id):
    stack_ready(stack_id)
    resources = aws('cloudformation', 'list-stack-resources', '--stack-name', stack_id)['StackResourceSummaries']
    instance = next((row.get('PhysicalResourceId') for row in resources if row['LogicalResourceId'] == 'Runner'), None)
    if not instance:
        return None
    response = aws('ssm', 'describe-instance-information', '--filters', f'Key=InstanceIds,Values={instance}')
    if any(row['PingStatus'] == 'Online' for row in response['InstanceInformationList']):
        return instance
    return None


def start_runner(instance, run, script, deadline):
    remaining = int((deadline - now()).total_seconds())
    if remaining < 1800:
        raise TimeoutError('less than 30 minutes available for qualification before expiry')
    command = aws('ssm', 'send-command', data=dict(InstanceIds=[instance],
        DocumentName='AWS-RunShellScript', TimeoutSeconds=120, Comment=run,
        Parameters={'commands': script.splitlines(),
                    'executionTimeout': [str(remaining - 150)]}))
    return command['Command']['CommandId']


def runner_result(instance, command):
    result = aws('ssm', 'get-command-invocation', '--instance-id', instance, '--command-id', command,
                 missing=r'\(InvocationDoesNotExist\)')
    if not result or result['Status'] in ('Pending', 'InProgress', 'Delayed', 'Cancelling'):
        return None
    summary = {key: result[key] for key in ('Status', 'ResponseCode')}
    diagnostic = result.get('StandardOutputContent', '').strip()
    if re.fullmatch(r'Runner stopped during (dependencies|harness|release|toolchain|python-setup|qualification)', diagnostic):
        summary['bootstrap'] = diagnostic
    return summary


def signal_bootstrap(stack_id):
    handle = aws('cloudformation', 'describe-stack-resource', '--stack-name', stack_id,
                 '--logical-resource-id', 'BootstrapHandle')['StackResourceDetail']
    payload = dict(Status='SUCCESS', UniqueId='bootstrap', Reason='Runner bootstrap succeeded', Data='')
    request = Request(handle['PhysicalResourceId'], data=json.dumps(payload).encode(),
                      headers={'Content-Type': ''}, method='PUT')
    try:
        with urlopen(request, timeout=30):
            pass
    except OSError:
        raise RuntimeError('could not signal runner bootstrap to CloudFormation') from None


def cleanup_state(run):
    current = stack_info(run)
    if current:
        return {'stack': current['StackStatus'], 'cleared': False}
    clusters = [row['ClusterName'] for row in aws('kafka', 'list-clusters-v2', '--cluster-name-filter',
                run)['ClusterInfoList'] if row['ClusterName'] in cluster_names(run)]
    tag_filter = f'Name=tag:{RUN_TAG},Values={run}'
    instances = [row['State']['Name'] for reservation in aws('ec2', 'describe-instances',
                 '--filters', tag_filter)['Reservations'] for row in reservation['Instances']
                 if row['State']['Name'] != 'terminated']
    volumes = aws('ec2', 'describe-volumes', '--filters', tag_filter)['Volumes']
    return dict(stack='absent', remaining_clusters=clusters, remaining_instance_states=instances,
                remaining_root_volumes=len(volumes), cleared=not (clusters or instances or volumes))


def resource_lifetimes(run):
    deleted = aws('cloudformation', 'list-stacks', '--stack-status-filter', 'DELETE_COMPLETE')['StackSummaries']
    stack = next((row for row in deleted if row['StackName'] == run), None)
    if not stack:
        return {}
    events = aws('cloudformation', 'describe-stack-events', '--stack-name', stack['StackId'])['StackEvents']
    result = {}
    for name in ('Serverless', 'Standard', 'Runner'):
        relevant = [event for event in events if event['LogicalResourceId'] == name]
        start = min((event['Timestamp'] for event in relevant if event['ResourceStatus'] == 'CREATE_IN_PROGRESS'),
                    default=None)
        end = max((event['Timestamp'] for event in relevant if event['ResourceStatus'] == 'DELETE_COMPLETE'),
                  default=None)
        if start and end:
            result[name] = dict(create_started_at=start, delete_completed_at=end,
                                seconds=(datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds())
    return result


def destroy(run):
    deadline = now() + timedelta(minutes=40)
    stack = stack_info(run)
    if stack and {'Key': RUN_TAG, 'Value': run} not in stack.get('Tags', []):
        raise ValueError('stack lacks the qualification run tag')
    if stack:
        stack_id = stack['StackId']

        def settled():
            current = stack_info(stack_id)
            status = current['StackStatus'] if current else 'absent'
            if status.endswith('_IN_PROGRESS') and status != 'DELETE_IN_PROGRESS':
                return None
            return status

        status = wait_for(settled, deadline)
        if status not in ('absent', 'DELETE_IN_PROGRESS', 'DELETE_COMPLETE'):
            if now() >= deadline:
                raise TimeoutError('stack operations exceeded the teardown deadline')
            aws('cloudformation', 'delete-stack', '--stack-name', stack_id, missing=MISSING_STACK)

    def deleted():
        state = cleanup_state(run)
        if state['stack'] == 'DELETE_FAILED':
            raise RuntimeError('CloudFormation stack is DELETE_FAILED; inspect its events and retry destroy')
        return state if state['cleared'] else None

    report = wait_for(deleted, deadline)
    if stack:
        aws('scheduler', 'delete-schedule', '--name', run, missing=r'\(ResourceNotFoundException\)')
    return dict(report, status='verified', checked_at=now().isoformat(), resource_lifetimes=resource_lifetimes(run))


def write(path, value):
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(value, indent=2) + '\n')
    temporary.replace(path)


def transfer(config, run, name, path, upload=False):
    if upload:
        aws('s3api', 'put-object', '--bucket', config['evidence_bucket'], '--key', f'{run}/{name}',
            '--expected-bucket-owner', config['account'], '--body', str(path),
            '--content-type', 'application/json', '--if-none-match', '*')
    else:
        return aws('s3api', 'get-object', '--bucket', config['evidence_bucket'], '--key', f'{run}/{name}',
                   '--expected-bucket-owner', config['account'], str(path), missing=r'\(NoSuchKey\)')


def run_attempt(config, run, tag, output, *, runner_public_ipv4=False):
    os.umask(0o077)
    output.mkdir(parents=True)
    report = dict(run_id=run, region=REGION, release=tag, status='inconclusive', stage='identity')
    write(output / 'controller.json', report)
    reserved = created = False
    try:
        if execute_command(['git', 'status', '--porcelain', '--untracked-files=all']).strip():
            raise ValueError('execute requires a clean qualification checkout')
        commit = execute_command(['git', 'rev-parse', 'HEAD']).strip()
        execute_command(['gh', 'api', f'repos/{REPOSITORY}/commits/{commit}', '--jq', '.sha'])
        report.update(verify_release(tag), harness_commit=commit, harness_dirty=False)
        write(output / 'controller.json', report)
        report['stage'] = 'preflight'
        body = preflight(config, run, runner_public_ipv4=runner_public_ipv4)
        rates, publication = live_prices()
        ipv4_price = live_public_ipv4_price() if runner_public_ipv4 else None
        proposed = plan(run, tag, rates, publication, public_ipv4_price=ipv4_price)
        report.update(proposed, stage='expiry-scheduling')
        write(output / 'controller.json', report)
        print(json.dumps(proposed, indent=2), flush=True)
        if proposed['estimate']['usd'] > 3:
            raise ValueError('refreshed estimate exceeds $3')
        transfer(config, run, 'plan.json', output / 'controller.json', upload=True)
        reserved = True
        schedule_expiry(config, run, proposed['expiry_trigger_at'])
        deadline = datetime.fromisoformat(proposed['expiry_trigger_at'])
        report['stage'] = 'provision'
        # Handle a lost create response too. The unique S3 reservation owns this stack name.
        created = True
        stack = aws('cloudformation', 'create-stack', '--stack-name', run, '--template-body', body,
                    '--capabilities', 'CAPABILITY_NAMED_IAM', '--role-arn', config['cloudformation_role'],
                    '--on-failure', 'ROLLBACK', '--tags', f'Key={RUN_TAG},Value={run}')['StackId']
        latest_start = deadline - timedelta(minutes=30)
        report['stage'] = 'bootstrap'
        instance = wait_for(lambda: online_runner(stack), latest_start)
        command = start_runner(instance, run, bootstrap_script(report), deadline)
        report['bootstrap'] = wait_for(lambda: runner_result(instance, command), latest_start)
        if report['bootstrap']['Status'] != 'Success':
            raise RuntimeError(f"runner bootstrap failed with status {report['bootstrap']['Status']}")
        signal_bootstrap(stack)
        report['stage'] = 'await-clusters'
        outputs = wait_for(lambda: stack_ready(stack), latest_start)
        report['stage'] = 'runner'
        command = start_runner(instance, run, qualification_script(outputs, config, report), deadline)
        report['ssm'] = wait_for(lambda: runner_result(instance, command), deadline)
        report['stage'] = 'collect'
    finally:
        try:
            if created:
                # Begin deletion before collecting the last durable report. The evidence bucket
                # belongs to the sandbox and survives deletion of the run stack.
                report['cleanup'] = {'status': 'unverified'}
                report['cleanup'] = destroy(run)
        finally:
            try:
                if reserved and transfer(config, run, 'runner.json', output / 'runner.json'):
                    status = json.loads((output / 'runner.json').read_text())['status']
                    if status == 'failed' or status == 'passed' and report.get('ssm', {}).get('Status') == 'Success':
                        report['status'] = status
            finally:
                report.update(finished_at=now().isoformat())
                write(output / 'controller.json', report)
                if reserved:
                    transfer(config, run, 'controller.json', output / 'controller.json', upload=True)
    return 0 if report['status'] == 'passed' and report['cleanup']['cleared'] else 1


def interrupted(_signum, _frame):
    raise KeyboardInterrupt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    verbs = parser.add_subparsers(dest='action', required=True)
    for action in ('plan', 'verify-release', 'execute', 'collect', 'destroy', 'verify-cleanup'):
        command = verbs.add_parser(action)
        if action != 'verify-release':
            command.add_argument('--run-id', required=True)
        if action in ('plan', 'verify-release', 'execute'):
            command.add_argument('--release', default=FIRST_RELEASE)
        if action in ('plan', 'execute'):
            command.add_argument('--runner-public-ipv4', action='store_true',
                                 help='assign one temporary public IPv4 address to the runner, with no inbound rules')
        if action in ('execute', 'collect', 'destroy', 'verify-cleanup'):
            command.add_argument('--config', type=Path, required=True)
        if action in ('execute', 'collect'):
            command.add_argument('--output', type=Path, required=True)
        if action == 'verify-cleanup':
            command.add_argument('--billed-usd', type=Decimal)
    args = parser.parse_args()
    if hasattr(args, 'run_id') and not RUN_ID.fullmatch(args.run_id):
        parser.error('run ID must be kaferry-msk- followed by 8–28 lowercase letters or digits')
    if hasattr(args, 'release') and not re.fullmatch(r'v[0-9]+\.[0-9]+\.[0-9]+', args.release):
        parser.error('release must be an explicit stable tag such as v0.14.0')
    if args.action == 'plan':
        result = plan(args.run_id, args.release,
                      public_ipv4_price=OFFLINE_IPV4_PRICE if args.runner_public_ipv4 else None)
    elif args.action == 'verify-release':
        result = verify_release(args.release)
    else:
        config = json.loads(args.config.read_text())
        account_check(config)
        run = args.run_id
        if args.action == 'execute':
            signal.signal(signal.SIGTERM, interrupted)
            return run_attempt(config, run, args.release, args.output, runner_public_ipv4=args.runner_public_ipv4)
        if args.action == 'collect':
            os.umask(0o077)
            args.output.mkdir(parents=True)
            status = {name: bool(transfer(config, run, name, args.output / name))
                      for name in ('plan.json', 'runner.json', 'controller.json')}
            print(json.dumps(status))
            return 0 if status['plan.json'] and status['runner.json'] else 1
        if args.action == 'destroy':
            result = destroy(run)
        else:
            result = cleanup_state(run)
            if result['cleared']:
                result.update(checked_at=now().isoformat(), resource_lifetimes=resource_lifetimes(run))
            if args.billed_usd is not None:
                if not args.billed_usd.is_finite() or args.billed_usd < 0:
                    parser.error('billed amount must be finite and nonnegative')
                with tempfile.TemporaryDirectory() as directory:
                    receipt = Path(directory) / 'plan.json'
                    if not transfer(config, run, 'plan.json', receipt):
                        raise ValueError('original cost estimate is missing')
                    estimated = Decimal(str(json.loads(receipt.read_text())['estimate']['usd']))
                    result['billing'] = dict(estimated_usd=str(estimated), billed_usd=str(args.billed_usd),
                                             difference_usd=str(args.billed_usd - estimated))
    print(json.dumps(result, indent=2))
    return 1 if result.get('cleared') is False else 0


if __name__ == '__main__':
    sys.exit(main())
