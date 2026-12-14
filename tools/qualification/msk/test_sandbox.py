"""Check the public runner opt-in before it can reach paid provisioning."""

from decimal import Decimal
import unittest
from unittest.mock import patch

from . import __main__ as controller
from .sandbox import template

CONFIG = dict(account='123456789012', vpc='vpc-11111111',
              broker_subnets=['subnet-11111111', 'subnet-22222222', 'subnet-33333333'],
              runner_subnet='subnet-11111111', evidence_bucket='qualification-fixture')
RUN = 'kaferry-msk-rehearsal'
INTERNET_ROUTE = {'DestinationCidrBlock': '0.0.0.0/0', 'State': 'active', 'GatewayId': 'igw-11111111'}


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
