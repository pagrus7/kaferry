"""Check MSK stack setup and teardown without provisioning resources."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import unittest
from unittest.mock import call, patch

from . import __main__ as controller
from .sandbox import template

CONFIG = dict(account='123456789012', vpc='vpc-11111111',
              broker_subnets=['subnet-11111111', 'subnet-22222222', 'subnet-33333333'],
              runner_subnet='subnet-11111111', evidence_bucket='qualification-fixture')
RUN = 'kaferry-msk-rehearsal'
INTERNET_ROUTE = {'DestinationCidrBlock': '0.0.0.0/0', 'State': 'active', 'GatewayId': 'igw-11111111'}


class BootstrapTests(unittest.TestCase):
    def test_both_clusters_wait_for_bootstrap(self):
        # When the qualification stack template is rendered
        resources = template(CONFIG, RUN, 'ami-11111111', '/dev/xvda')['Resources']

        # Then neither cluster can start until the runner's wait condition succeeds
        for cluster in ('Serverless', 'Standard'):
            self.assertEqual(resources[cluster]['DependsOn'], 'BootstrapReady')
        ready = resources['BootstrapReady']
        self.assertEqual(ready['Type'], 'AWS::CloudFormation::WaitCondition')
        self.assertEqual(ready['DependsOn'], 'Runner')
        self.assertEqual(ready['Properties']['Timeout'], '900')
        handle = ready['Properties']['Handle']['Ref']
        self.assertEqual(resources[handle]['Type'], 'AWS::CloudFormation::WaitConditionHandle')

    @patch.object(controller, 'urlopen')
    @patch.object(controller, 'aws')
    def test_signal_uses_handle_url_and_empty_content_type(self, aws, urlopen):
        # Given the handle's physical resource ID
        url = 'https://example.com/signal?signature=example'
        aws.return_value = {'StackResourceDetail': {'PhysicalResourceId': url}}

        # When bootstrap success is signalled
        controller.signal_bootstrap('stack-id')

        # Then the controller sends the success payload to that URL
        aws.assert_called_once_with('cloudformation', 'describe-stack-resource', '--stack-name', 'stack-id',
                                    '--logical-resource-id', 'BootstrapHandle')
        request, = urlopen.call_args.args
        self.assertEqual(request.full_url, url)
        self.assertEqual(request.get_method(), 'PUT')
        self.assertEqual(request.get_header('Content-type'), '')
        self.assertEqual(json.loads(request.data)['Status'], 'SUCCESS')


class DestroyTests(unittest.TestCase):
    @patch.object(controller, 'resource_lifetimes', return_value={})
    @patch.object(controller, 'cleanup_state', return_value={'stack': 'absent', 'cleared': True})
    @patch.object(controller.time, 'sleep')
    @patch.object(controller, 'stack_info')
    @patch.object(controller, 'aws')
    def test_delete_waits_until_creation_and_rollback_settle(self, aws, stack_info, sleep, cleanup, lifetimes):
        # Given a creating stack that will roll back
        states = iter(('CREATE_IN_PROGRESS', 'CREATE_IN_PROGRESS', 'ROLLBACK_IN_PROGRESS', 'ROLLBACK_COMPLETE'))

        def describe(_):
            aws.assert_not_called()
            return dict(StackId='stack-id', StackStatus=next(states), Tags=[{'Key': controller.RUN_TAG, 'Value': RUN}])

        stack_info.side_effect = describe

        # When teardown runs
        result = controller.destroy(RUN)

        # Then deletion follows rollback and cleanup is verified
        self.assertTrue(result['cleared'])
        self.assertEqual(sleep.call_count, 2)
        self.assertEqual(aws.call_args_list[0], call('cloudformation', 'delete-stack', '--stack-name', 'stack-id',
                                                   missing=controller.MISSING_STACK))
        cleanup.assert_called_once_with(RUN)
        lifetimes.assert_called_once_with(RUN)

    @patch.object(controller.time, 'sleep')
    @patch.object(controller, 'now')
    @patch.object(controller, 'stack_info')
    @patch.object(controller, 'aws')
    def test_delete_does_not_start_after_settlement_times_out(self, aws, stack_info, now, sleep):
        # Given a stack whose update cleanup outlasts the teardown deadline
        started = datetime(2026, 1, 1, tzinfo=timezone.utc)
        now.side_effect = [started, started + timedelta(minutes=40)]
        stack_info.return_value = dict(StackId='stack-id', StackStatus='UPDATE_COMPLETE_CLEANUP_IN_PROGRESS',
                                       Tags=[{'Key': controller.RUN_TAG, 'Value': RUN}])

        # When teardown reaches the deadline
        with self.assertRaises(TimeoutError):
            controller.destroy(RUN)

        # Then the controller never requests deletion
        aws.assert_not_called()
        sleep.assert_not_called()


class PublicRunnerTests(unittest.TestCase):
    def test_address_opt_in_is_limited_to_the_runner_and_included_in_the_plan(self):
        for price in (None, controller.OFFLINE_IPV4_PRICE):
            with self.subTest(public_ipv4=bool(price)):
                plan = controller.plan(RUN, 'v0.14.0', public_ipv4_price=price)
                resources = template(CONFIG, RUN, 'ami-11111111', '/dev/xvda',
                                     runner_public_ipv4=bool(price))['Resources']
                interface, = resources['Launch']['Properties']['LaunchTemplateData']['NetworkInterfaces']
                self.assertEqual(interface['AssociatePublicIpAddress'], bool(price))
                self.assertEqual(interface['Groups'], [{'Ref': 'RunnerSecurity'}])
                self.assertFalse(resources['RunnerSecurity']['Properties'].get('SecurityGroupIngress'))
                broker = resources['Standard']['Properties']['BrokerNodeGroupInfo']
                self.assertEqual(broker['ConnectivityInfo']['PublicAccess']['Type'], 'DISABLED')
                self.assertEqual(plan['resources']['runner_public_ipv4_addresses'], int(bool(price)))
                self.assertEqual(plan['estimate']['runner_public_ipv4_usd'], 0.0075 if price else 0)
                self.assertEqual(Decimal(str(plan['estimate']['usd'])), Decimal('1.80' if price else '1.79'))

    @patch.object(controller, 'aws')
    def test_explicit_runner_route_overrides_the_main_table(self, aws):
        subnet = {'SubnetId': CONFIG['runner_subnet'], 'BlockPublicAccessStates': {'InternetGatewayBlockMode': 'off'}}
        main = {'Associations': [{'Main': True}], 'Routes': [INTERNET_ROUTE]}
        override = {'Associations': [{'SubnetId': subnet['SubnetId']}], 'Routes': []}
        aws.return_value = {'RouteTables': [main, override]}
        with self.assertRaisesRegex(ValueError, 'active IPv4 default route'):
            controller.require_public_runner_route(CONFIG, subnet)
        aws.return_value = {'RouteTables': [main]}
        controller.require_public_runner_route(CONFIG, subnet)

    @patch.object(controller, 'aws')
    def test_active_gateway_route_cannot_validate_a_pending_or_failed_association(self, aws):
        subnet = {'SubnetId': CONFIG['runner_subnet']}
        association = dict(subnet, AssociationState={})
        table = {'Associations': [association], 'Routes': [INTERNET_ROUTE]}
        aws.return_value = {'RouteTables': [table]}
        for state in ('associating', 'failed'):
            with self.subTest(state=state):
                association['AssociationState']['State'] = state
                with self.assertRaisesRegex(ValueError, 'route table association is not ready'):
                    controller.require_public_runner_route(CONFIG, subnet)

    @patch.object(controller, 'aws')
    def test_missing_subnet_mode_requires_regional_block_public_access_evidence(self, aws):
        subnet = {'SubnetId': CONFIG['runner_subnet'], 'OwnerId': CONFIG['account']}
        tables = {'RouteTables': [{'Associations': [{'Main': True}], 'Routes': [INTERNET_ROUTE]}]}
        aws.side_effect = [tables, {}, tables, {'VpcBlockPublicAccessOptions': {'InternetGatewayBlockMode': 'off'}}]
        with self.assertRaisesRegex(ValueError, 'could not verify VPC Block Public Access'):
            controller.require_public_runner_route(CONFIG, subnet)
        controller.require_public_runner_route(CONFIG, subnet)
        self.assertEqual(aws.call_args.args, ('ec2', 'describe-vpc-block-public-access-options'))

    @patch.object(controller, 'aws')
    def test_caller_regional_mode_cannot_validate_a_shared_subnet(self, aws):
        subnet = {'SubnetId': CONFIG['runner_subnet'], 'OwnerId': '210987654321'}
        aws.return_value = {'RouteTables': [{'Associations': [{'Main': True}], 'Routes': [INTERNET_ROUTE]}]}
        with self.assertRaisesRegex(ValueError, 'non-owned runner subnet'):
            controller.require_public_runner_route(CONFIG, subnet)
        self.assertEqual(aws.call_count, 1)

    @patch.object(controller, 'aws')
    def test_gateway_route_alone_does_not_override_vpc_block_public_access(self, aws):
        subnet = {'SubnetId': CONFIG['runner_subnet'],
                  'BlockPublicAccessStates': {'InternetGatewayBlockMode': 'block-bidirectional'}}
        route_tables = {'RouteTables': [{'Associations': [{'Main': True}], 'Routes': [INTERNET_ROUTE]}]}
        exception = {'ResourceArn': 'arn:aws:ec2:us-east-1:123456789012:subnet/subnet-11111111',
                     'InternetGatewayExclusionMode': 'allow-egress', 'State': 'create-complete'}
        allowed = dict(exception, InternetGatewayExclusionMode='allow-bidirectional')
        aws.side_effect = [route_tables, {'VpcBlockPublicAccessExclusions': [exception]},
                           route_tables, {'VpcBlockPublicAccessExclusions': [allowed]}]
        with self.assertRaisesRegex(ValueError, 'Block Public Access disallows'):
            controller.require_public_runner_route(CONFIG, subnet)
        controller.require_public_runner_route(CONFIG, subnet)


if __name__ == '__main__':
    unittest.main()
