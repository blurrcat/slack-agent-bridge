import unittest

from slack_agent_bridge.commands import CloseCommand, InterruptCommand, InvalidCommand, JoinCommand, parse_command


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
        self.assertEqual(parse_command("!join https://example.test/thread"),
                         JoinCommand("https://example.test/thread", None))
        self.assertEqual(parse_command("!join <https://example.test/thread|thread> a prompt"),
                         JoinCommand("https://example.test/thread", "a prompt"))

    def test_join_requires_a_thread_link(self):
        for text in ("!join", "!join   ", "!join <> a prompt"):
            with self.subTest(text=text):
                self.assertIsInstance(parse_command(text), InvalidCommand)

    def test_ordinary_text_and_unsupported_command_forms(self):
        for text in (
            "done", "end", "done *Sent using* <@UCONNECTOR>", "end *Sent using* <@UCONNECTOR>",
            "please !done", "!esc now", "!escape", "!join\tthread", "!joining thread",
        ):
            with self.subTest(text=text):
                self.assertIsNone(parse_command(text))
