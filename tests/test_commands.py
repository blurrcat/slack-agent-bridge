import unittest

from slack_agent_bridge.commands import CloseCommand, InterruptCommand, JoinCommand, parse_command


class CommandParserTests(unittest.TestCase):
    def test_close_aliases_match_by_prefix(self):
        for text in (
            " !done ", "!end", "!done now", "!endpoint", "!end\nnow",
            "!done *Sent using* <@UCONNECTOR>", "!end *Sent using* <@UCONNECTOR>",
        ):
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
            "please !done", "!esc now", "!escape", "!join\tthread", "!joining thread",
        ):
            with self.subTest(text=text):
                self.assertIsNone(parse_command(text))
