"""Check the MSK stack template without provisioning resources."""

from decimal import Decimal
import unittest

from . import __main__ as controller
from .sandbox import template

CONFIG = dict(account='123456789012', vpc='vpc-11111111',
              broker_subnets=['subnet-11111111', 'subnet-22222222', 'subnet-33333333'],
              runner_subnet='subnet-11111111', evidence_bucket='qualification-fixture')
RUN = 'kaferry-msk-rehearsal'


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


if __name__ == '__main__':
    unittest.main()
