from io import StringIO
import unittest

from comment_import import load_comments_from_csv


class CommentImportTests(unittest.TestCase):
    def test_loads_xquik_text_export_column(self):
        csv_data = StringIO("text,createdAt\nLoved the release,2026-01-01\n,2026-01-02\n")

        comments = load_comments_from_csv(csv_data)

        self.assertEqual(comments, ["Loved the release"])

    def test_loads_youtube_display_message_column(self):
        csv_data = StringIO("displayMessage,author\nGreat stream,Sam\n")

        comments = load_comments_from_csv(csv_data)

        self.assertEqual(comments, ["Great stream"])

    def test_rejects_missing_comment_column(self):
        csv_data = StringIO("author,createdAt\nSam,2026-01-01\n")

        with self.assertRaisesRegex(ValueError, "comment text column"):
            load_comments_from_csv(csv_data)


if __name__ == "__main__":
    unittest.main()
