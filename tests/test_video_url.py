import unittest

from video_url import extract_video_id


class VideoUrlTests(unittest.TestCase):
    def test_extracts_supported_youtube_urls(self):
        video_id = "dQw4w9WgXcQ"

        urls = (
            f"https://www.youtube.com/watch?v={video_id}&feature=share",
            f"https://youtu.be/{video_id}?si=example",
            f"https://www.youtube.com/shorts/{video_id}",
            f"https://www.youtube.com/live/{video_id}",
            f"https://www.youtube.com/embed/{video_id}",
        )

        self.assertEqual([extract_video_id(url) for url in urls], [video_id] * len(urls))

    def test_rejects_untrusted_or_malformed_urls(self):
        urls = (
            "https://example.com/watch?v=dQw4w9WgXcQ",
            "https://youtube.com.example.org/watch?v=dQw4w9WgXcQ",
            "https://www.youtube.com/watch?v=too-short",
            "not-a-url",
        )

        self.assertEqual([extract_video_id(url) for url in urls], [None] * len(urls))


if __name__ == "__main__":
    unittest.main()
