import csv
import os

from twisted.trial.unittest import TestCase

from jasmin.protocols.http.endpoints import encode_short_message
from jasmin.protocols.http.errors import UrlArgsValidationError
from jasmin.protocols.smpp.operations import SMPPOperationFactory, chained_pdus

CASES = os.path.join(
    os.path.dirname(__file__), '..', '..', '..', '..', '..', '..',
    'docs', 'reference', 'spec-tables', 'carrier-wire-cases.csv',
)
UDH_LENGTH = 6


class SendRequest:
    def __init__(self, content, coding):
        self.args = {b'content': [content], b'coding': [coding]}


class CarrierWireConformanceTestCase(TestCase):

    def test_every_message_leaves_as_the_bytes_the_carrier_delivered(self):
        if not os.path.exists(CASES):
            self.skipTest(
                'The shared case table lives in the platform repo; the engine is checked out on its own here.'
            )

        with open(CASES, encoding='utf-8') as handle:
            cases = list(csv.DictReader(line for line in handle if not line.startswith('#')))

        wrong = []
        for case in cases:
            text = ''.join(chr(int(code, 16)) for code in case['codepoints'].split())
            coding = case['data_coding']
            content = text.encode() if coding == '0' else text.encode('utf_16_be')
            pdu = SMPPOperationFactory(long_content_split='udh').SubmitSM(
                source_addr='1423',
                destination_addr='06155423',
                short_message=encode_short_message(SendRequest(content, coding.encode())),
                data_coding=int(coding),
            )

            parts = [segment.params['short_message'] for segment in chained_pdus(pdu)]
            if len(parts) > 1:
                parts = [part[UDH_LENGTH:] for part in parts]

            if [part.hex().upper() for part in parts] != case['parts'].split():
                wrong.append(case['case'])

        self.assertEqual(wrong, [])

    def test_a_character_the_carrier_changes_is_refused_rather_than_sent(self):
        for text in ('caf\u00e9', '\u20ac5', '`code`', 'tab\there', '\u12a0\u1241\u121d'):
            with self.assertRaises(UrlArgsValidationError):
                encode_short_message(SendRequest(text.encode(), b'0'))
