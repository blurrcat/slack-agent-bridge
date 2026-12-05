import unittest

from slack_agent_bridge.commands import CloseCommand, InterruptCommand, JoinCommand, parse_command


class CommandParserTests(unittest.TestCase):
    def test_close_aliases_with_and_without_connector_attribution(self):
        for text in (" !done ", "!end", "!done *Sent using* <@UCONNECTOR>", "!end *Sent using* <@UCONNECTOR>"):
            with self.subTest(text=text):
                self.assertEqual(parse_command(text), CloseCommand())

    def test_interrupt_and_join(self):
        self.assertEqual(parse_command("!esc"), InterruptCommand())
        self.assertEqual(parse_command("!join"), JoinCommand(None))
        self.assertEqual(parse_command("!join https://example.test/thread a prompt"),
                         JoinCommand("https://example.test/thread a prompt"))

    def test_ordinary_text_and_unsupported_command_forms(self):
        for text in (
            "done", "end", "done *Sent using* <@UCONNECTOR>", "end *Sent using* <@UCONNECTOR>",
            "!done now", "!end *Sent using* <@UCONNECTOR> now", "!done  *Sent using* <@UCONNECTOR>",
            "!esc *Sent using* <@UCONNECTOR>", "!join\tthread",
        ):
            with self.subTest(text=text):
                self.assertIsNone(parse_command(text))
