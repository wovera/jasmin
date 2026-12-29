from datetime import datetime, timedelta

from twisted.internet import defer

from jasmin.protocols.smpp.configs import SMPPClientConfig
from jasmin.protocols.smpp.operations import SMPPOperationFactory
from tests.managers.test_managers import SMPPClientPBProxyTestCase, waitFor


class SubmitReceiptMapTestCase(SMPPClientPBProxyTestCase):
    @defer.inlineCallbacks
    def setUp(self):
        yield SMPPClientPBProxyTestCase.setUp(self)
        self.redisClient = self.clientManagerPB.redisClient
        yield self.connect('127.0.0.1', self.pbPort)
        yield self.add(self.defaultConfig)
        yield waitFor(1)

    @defer.inlineCallbacks
    def queued(self):
        yield waitFor(1)
        # Read the submit queue depth without consuming; the connector is added-but-not-started, so nothing drains it.
        frame = yield self.amqpBroker.chan.queue_declare(queue='submit.sm.%s' % self.defaultConfig.id, passive=True)
        defer.returnValue(frame.method.message_count)

    def submit(self, msgid, dlr_level=3, validity_period=None):
        pdu = SMPPOperationFactory(SMPPClientConfig(id='defaultId')).SubmitSM(
            source_addr='1423', destination_addr='06155423', short_message='Hello world !')
        return self.clientManagerPB.perspective_submit_sm(
            uid='test_user', cid=self.defaultConfig.id, SubmitSmPDU=pdu, submit_sm_bill=None, pickled=False,
            dlr_level=dlr_level, msgid=msgid, validity_period=validity_period)

    @defer.inlineCallbacks
    def mappedWhenPublished(self, msgid, dlr_level):
        mapped = []
        publish = self.clientManagerPB.submit_chan.basic_publish

        @defer.inlineCallbacks
        def publishObservingTheMap(**kwargs):
            mapped.append(bool((yield self.redisClient.exists('dlr:%s' % msgid))))
            yield publish(**kwargs)

        self.patch(self.clientManagerPB.submit_chan, 'basic_publish', publishObservingTheMap)
        yield self.submit(msgid, dlr_level)
        defer.returnValue(mapped)

    @defer.inlineCallbacks
    def test_the_receipt_map_is_written_before_the_submit_is_published(self):
        mapped = yield self.mappedWhenPublished('77777777-7777-7777-7777-777777777777', dlr_level=1)

        self.assertEqual(mapped, [True])

    @defer.inlineCallbacks
    def test_no_map_is_written_when_no_receipt_was_requested(self):
        mapped = yield self.mappedWhenPublished('88888888-8888-8888-8888-888888888888', dlr_level=0)

        self.assertEqual(mapped, [False])

    @defer.inlineCallbacks
    def test_a_submit_whose_receipt_cannot_be_mapped_is_refused(self):
        self.clientManagerPB.redisClient = None

        result = yield self.submit(msgid=None)

        self.assertIs(result, False)
        self.assertEqual((yield self.queued()), 0)

    @defer.inlineCallbacks
    def test_the_receipt_map_outlives_the_message_validity(self):
        msgid = '99999999-9999-9999-9999-999999999999'
        validity = timedelta(days=3)

        yield self.submit(msgid, validity_period=str(datetime.now() + validity))

        expected = validity.total_seconds() + self.defaultConfig.dlr_expiry
        receipt_expiry = yield self.redisClient.hget('dlr:%s' % msgid, 'expiry')
        self.assertApproximates((yield self.redisClient.ttl('dlr:%s' % msgid)), expected, 10)
        self.assertApproximates(receipt_expiry, expected, 10)

    @defer.inlineCallbacks
    def test_a_submit_redis_failed_on_is_queued_when_it_is_sent_again(self):
        msgid = '55555555-5555-5555-5555-555555555555'
        hmset = self.redisClient.hmset
        self.redisClient.hmset = lambda *a, **k: defer.fail(IOError('redis unavailable'))

        yield self.assertFailure(self.submit(msgid), IOError)
        self.assertEqual((yield self.queued()), 0)

        self.redisClient.hmset = hmset
        self.assertEqual((yield self.submit(msgid)), msgid)
        self.assertEqual((yield self.queued()), 1)
