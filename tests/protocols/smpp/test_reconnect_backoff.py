import gc
from unittest.mock import Mock

from smpp.pdu.error import SMPPSessionInitTimoutError
from smpp.twisted.protocol import SMPPClientProtocol as twistedSMPPClientProtocol
from smpp.twisted.protocol import SMPPSessionStates
from twisted.internet import defer, reactor, task
from twisted.internet.protocol import Factory
from twisted.trial.unittest import TestCase

from jasmin.managers.configs import SMPPClientPBConfig
from jasmin.protocols.smpp import factory as factory_module
from jasmin.protocols.smpp.configs import SMPPClientConfig
from jasmin.protocols.smpp.factory import SMPPClientFactory
from jasmin.protocols.smpp.protocol import SMPPClientProtocol
from jasmin.protocols.smpp.services import SMPPClientService


class SMPPReconnectBackoffTestCase(TestCase):
    def setUp(self):
        self.clock = task.Clock()
        self.patch(factory_module, 'reactor', self.clock)
        self.factory = SMPPClientFactory(SMPPClientConfig(id='backoff'))

    def _delays(self, count, event):
        delays = []
        for _ in range(count):
            event(Mock(), Exception('bind rejected'))
            delays.append(self.factory.reconnectTimer.getTime() - self.clock.seconds())
            self.factory.reconnectTimer.cancel()
        return delays

    def _assert_doubling(self, base, delays):
        for attempt, delay in enumerate(delays):
            self.assertTrue(0.75 * base * 2 ** attempt <= delay <= 1.25 * base * 2 ** attempt, delays)

    def test_a_connection_lost_again_and_again_backs_off(self):
        self._assert_doubling(self.factory.config.reconnectOnConnectionLossDelay,
                              self._delays(4, self.factory.clientConnectionLost))

    def test_a_connection_refused_again_and_again_backs_off(self):
        self._assert_doubling(self.factory.config.reconnectOnConnectionFailureDelay,
                              self._delays(4, self.factory.clientConnectionFailed))

    def test_only_a_successful_bind_restarts_the_backoff(self):
        self._delays(3, self.factory.clientConnectionLost)
        protocol = SMPPClientProtocol()
        protocol.factory = self.factory
        self.patch(twistedSMPPClientProtocol, 'bindSucceeded', lambda protocol, result, nextState: result)

        protocol.bindSucceeded(None, SMPPSessionStates.BOUND_TRX)

        self.assertEqual(self.factory.reconnectAttempts, 0)

    def test_a_first_bind_the_smsc_never_answers_leaves_the_service_running_only_if_it_reconnects(self):
        for reconnects in (True, False):
            self.factory.config.reconnectOnConnectionLoss = reconnects
            service = SMPPClientService(self.factory.config, SMPPClientPBConfig())
            service.SMPPClientFactory.connectAndBind = Mock(
                return_value=defer.fail(SMPPSessionInitTimoutError('no bind_resp')))

            service.startService()

            self.assertEqual(bool(service.running), reconnects)

    def test_a_reconnection_that_fails_leaves_no_unhandled_error(self):
        self.factory.connectDeferred = defer.succeed(None)

        self.factory.reConnect(Mock())
        self.factory.connectDeferred.errback(ConnectionRefusedError())
        self.factory.connectDeferred = None
        gc.collect()

        self.assertEqual(self.flushLoggedErrors(), [])


class StopWhileConnectingTestCase(TestCase):
    @defer.inlineCallbacks
    def test_a_service_stopped_while_it_connects_never_reaches_the_smsc(self):
        smsc = Factory()
        smsc.buildProtocol = Mock(return_value=None)
        port = reactor.listenTCP(0, smsc, interface='127.0.0.1')
        self.addCleanup(port.stopListening)
        service = SMPPClientService(SMPPClientConfig(id='stopped', port=port.getHost().port), SMPPClientPBConfig())

        service.startService()
        service.stopService()
        yield task.deferLater(reactor, 0.5, lambda: None)

        smsc.buildProtocol.assert_not_called()
        self.assertEqual(service.stopCounter, 1)
