"""CloudFormation resources for one MSK qualification attempt."""

REGION = 'us-east-1'
VERSION = '3.9.x'
BROKER = 'kafka.t3.small'
RUNNER = 't3.medium'
RUN_TAG = 'KaferryQualification'
# The fixture role is denied writes to topics with this suffix.
STREAM_OUTPUT = '-stream-output'

IAM = {'Sasl': {'Iam': {'Enabled': True}}}


def allow(actions, resources):
    return {'Effect': 'Allow', 'Action': actions.split(), 'Resource': resources}


def policy(name, statements):
    return {'PolicyName': name, 'PolicyDocument': {'Version': '2012-10-17', 'Statement': statements}}


def trust(principal, action):
    return {'Version': '2012-10-17', 'Statement': [{'Effect': 'Allow', 'Action': action, 'Principal': principal}]}


def resource(kind, **properties):
    return {'Type': 'AWS::' + kind, 'Properties': properties}


def ref(name):
    return {'Ref': name}


def getatt(name, attribute):
    return {'Fn::GetAtt': [name, attribute]}


def template(config, run, image, root_device, *, runner_public_ipv4=False):
    account = config['account']
    subnets = config['broker_subnets']
    clusters = [run + '-serverless', run + '-standard']
    tags = [{'Key': RUN_TAG, 'Value': run}]
    kafka = f'arn:aws:kafka:{REGION}:{account}:'
    cluster_arns = [kafka + f'cluster/{name}/*' for name in clusters]
    topics = [kafka + f'topic/{name}/*/kaferry-qualification-*' for name in clusters]
    groups = [kafka + f'group/{name}/*/{prefix}*' for name in clusters
              for prefix in ('kaferry-qualification-', 'qualification-check-')]
    fixture_arn = f'arn:aws:iam::{account}:role/{run}-fixture'
    copier_arn = f'arn:aws:iam::{account}:role/{run}-copier'
    base = [
        allow('kafka-cluster:Connect kafka-cluster:DescribeCluster kafka-cluster:WriteDataIdempotently', cluster_arns),
        allow('kafka-cluster:DescribeTopic kafka-cluster:ReadData kafka-cluster:WriteData', topics),
        allow('kafka-cluster:DescribeGroup kafka-cluster:AlterGroup', groups),
    ]
    fixture = [
        allow('kafka-cluster:CreateTopic kafka-cluster:DeleteTopic kafka-cluster:DescribeTopicDynamicConfiguration', topics),
        allow('kafka:GetBootstrapBrokers kafka:DescribeClusterV2 kafka:ListNodes', cluster_arns),
        allow('kafka:RebootBroker kafka:ListClusterOperations', cluster_arns[1]),
        allow('sts:AssumeRole', copier_arn),
        allow('s3:PutObject', f"arn:aws:s3:::{config['evidence_bucket']}/{run}/runner.json"),
        dict(allow('kafka-cluster:WriteData', [kafka + f'topic/{name}/*/kaferry-qualification-*{STREAM_OUTPUT}' for name in clusters]),
             Effect='Deny'),
    ]
    copier = [
        dict(allow('kafka-cluster:WriteData', kafka + f'topic/{clusters[1]}/*/kaferry-qualification-*-denied'),
             Effect='Deny'),
    ]
    resources = {
        'RunnerSecurity': resource('EC2::SecurityGroup', VpcId=config['vpc'],
                                   GroupDescription='Outbound access for qualification and SSM', Tags=tags),
        'BrokerSecurity': resource('EC2::SecurityGroup', VpcId=config['vpc'], Tags=tags,
                                   GroupDescription='Private Kafka IAM from qualification runner',
                                   SecurityGroupIngress=[dict(IpProtocol='tcp', FromPort=9098, ToPort=9098,
                                                              SourceSecurityGroupId=ref('RunnerSecurity'))]),
        'Serverless': resource('MSK::ServerlessCluster', ClusterName=clusters[0], ClientAuthentication=IAM,
                               VpcConfigs=[dict(SubnetIds=subnets, SecurityGroups=[ref('BrokerSecurity')])],
                               Tags={RUN_TAG: run}),
        'Standard': resource('MSK::Cluster', ClusterName=clusters[1], KafkaVersion=VERSION,
                             NumberOfBrokerNodes=3, ClientAuthentication=IAM,
                             EncryptionInfo={'EncryptionInTransit': {'ClientBroker': 'TLS', 'InCluster': True}},
                             BrokerNodeGroupInfo=dict(InstanceType=BROKER, ClientSubnets=subnets,
                                                      SecurityGroups=[ref('BrokerSecurity')],
                                                      ConnectivityInfo={'PublicAccess': {'Type': 'DISABLED'}},
                                                      StorageInfo={'EBSStorageInfo': {'VolumeSize': 10}}),
                             Tags={RUN_TAG: run}),
        'Fixture': resource('IAM::Role', RoleName=run + '-fixture',
                            AssumeRolePolicyDocument=trust({'Service': 'ec2.amazonaws.com'}, 'sts:AssumeRole'),
                            ManagedPolicyArns=['arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore'],
                            Policies=[policy('Qualification', base + fixture)], Tags=tags),
        'Copier': resource('IAM::Role', RoleName=run + '-copier',
                           AssumeRolePolicyDocument=trust({'AWS': fixture_arn}, 'sts:AssumeRole'),
                           Policies=[policy('Copy', base + copier)], Tags=tags),
        'Profile': resource('IAM::InstanceProfile', Roles=[ref('Fixture')]),
        'Launch': resource('EC2::LaunchTemplate', LaunchTemplateData={
            'ImageId': image, 'InstanceType': RUNNER,
            'IamInstanceProfile': {'Name': ref('Profile')},
            'MetadataOptions': {'HttpTokens': 'required'},
            'CreditSpecification': {'CpuCredits': 'standard'},
            'NetworkInterfaces': [{'DeviceIndex': 0, 'AssociatePublicIpAddress': runner_public_ipv4,
                                   'SubnetId': config['runner_subnet'], 'Groups': [ref('RunnerSecurity')]}],
            'BlockDeviceMappings': [{'DeviceName': root_device, 'Ebs': {
                'DeleteOnTermination': True, 'Encrypted': True, 'VolumeSize': 12, 'VolumeType': 'gp3'}}],
            'TagSpecifications': [{'ResourceType': 'volume', 'Tags': tags}],
        }),
        'Runner': resource('EC2::Instance', LaunchTemplate={'LaunchTemplateId': ref('Launch'),
                                                            'Version': getatt('Launch', 'LatestVersionNumber')}, Tags=tags),
        'BootstrapHandle': {'Type': 'AWS::CloudFormation::WaitConditionHandle'},
        'BootstrapReady': resource('CloudFormation::WaitCondition', Handle=ref('BootstrapHandle'), Timeout='900'),
    }
    resources['Copier']['DependsOn'] = 'Fixture'
    resources['Runner']['DependsOn'] = 'Copier'
    resources['BootstrapReady']['DependsOn'] = 'Runner'
    resources['Serverless']['DependsOn'] = 'BootstrapReady'
    resources['Standard']['DependsOn'] = 'BootstrapReady'
    return {'Resources': resources,
            'Outputs': {name: {'Value': value} for name, value in (
                ('Serverless', ref('Serverless')), ('Standard', ref('Standard')),
                ('Copier', getatt('Copier', 'Arn')), ('Runner', ref('Runner')))}}
