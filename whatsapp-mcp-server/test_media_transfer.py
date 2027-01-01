import asyncio
import base64
import hashlib
import os
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import mcp.types as types
from pydantic import AnyUrl
import main


class TestMediaTransfer(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.chat_jid = "56942810628351@lid"
        self.msg_id_1 = "AC1C6F25369A04584D12296BE849F122"
        self.msg_id_2 = "AC353CB94CE95CF73F97F1D090D7E9BC"
        self.chat_dir = os.path.join(self.tmpdir.name, self.chat_jid)
        os.makedirs(self.chat_dir, exist_ok=True)

        self.stl_1_bytes = os.urandom(291184)
        self.stl_1_path = os.path.join(self.chat_dir, "01_Reel_Body_V2.STL")
        with open(self.stl_1_path, "wb") as f:
            f.write(self.stl_1_bytes)
        self.stl_1_sha = hashlib.sha256(self.stl_1_bytes).hexdigest()

        self.stl_2_bytes = os.urandom(328684)
        self.stl_2_path = os.path.join(self.chat_dir, "02_Top_Cover_V2.STL")
        with open(self.stl_2_path, "wb") as f:
            f.write(self.stl_2_bytes)
        self.stl_2_sha = hashlib.sha256(self.stl_2_bytes).hexdigest()

        self.audio_bytes = b"OggS" + os.urandom(1024)
        self.audio_path = os.path.join(self.chat_dir, "voice.ogg")
        with open(self.audio_path, "wb") as f:
            f.write(self.audio_bytes)
        self.audio_sha = hashlib.sha256(self.audio_bytes).hexdigest()

        self.outside_file = tempfile.NamedTemporaryFile(delete=False)
        self.outside_file.write(b"secret outside store")
        self.outside_file.close()

        self.files = {
            (self.msg_id_1, self.chat_jid): self.stl_1_path,
            (self.msg_id_2, self.chat_jid): self.stl_2_path,
            ("AUDIO_1", self.chat_jid): self.audio_path,
        }

        self.store_patch = patch.object(main, "STORE_DIR", os.path.realpath(self.tmpdir.name))
        self.dl_patch = patch.object(
            main,
            "whatsapp_download_media",
            side_effect=lambda msg_id, chat_jid: self.files.get((msg_id, chat_jid)),
        )
        self.store_patch.start()
        self.dl_patch.start()
        main._listed_resource_uris.clear()
        main.mcp._resource_manager._resources.clear()

    def tearDown(self):
        main._listed_resource_uris.clear()
        main.mcp._resource_manager._resources.clear()
        self.store_patch.stop()
        self.dl_patch.stop()
        self.tmpdir.cleanup()
        if os.path.exists(self.outside_file.name):
            os.unlink(self.outside_file.name)

    def _call_read_resource_handler(self, uri: str):
        handler = main.mcp._mcp_server.request_handlers[types.ReadResourceRequest]
        req = types.ReadResourceRequest(params=types.ReadResourceRequestParams(uri=AnyUrl(uri)))
        return asyncio.run(handler(req))

    def test_resource_template_advertises_binary_mime(self):
        templates = asyncio.run(main.mcp.list_resource_templates())
        uris = {t.uriTemplate: t for t in templates}
        tpl = uris["whatsapp://media/{chat_jid}/{message_id}"]
        self.assertEqual(tpl.mimeType, "application/octet-stream")

    def test_read_resource_stl_literal_and_percent_encoded(self):
        for chat_part in (self.chat_jid, self.chat_jid.replace("@", "%40")):
            uri = f"whatsapp://media/{chat_part}/{self.msg_id_1}"
            res = self._call_read_resource_handler(uri)
            contents = res.root.contents
            self.assertEqual(len(contents), 1)
            item = contents[0]
            self.assertIsInstance(item, types.BlobResourceContents)
            self.assertEqual(item.mimeType, "model/stl")
            decoded = base64.b64decode(item.blob)
            self.assertEqual(len(decoded), 291184)
            self.assertEqual(hashlib.sha256(decoded).hexdigest(), self.stl_1_sha)

        uri2 = f"whatsapp://media/{self.chat_jid}/{self.msg_id_2}"
        item2 = self._call_read_resource_handler(uri2).root.contents[0]
        decoded2 = base64.b64decode(item2.blob)
        self.assertEqual(len(decoded2), 328684)
        self.assertEqual(hashlib.sha256(decoded2).hexdigest(), self.stl_2_sha)

    def test_read_resource_audio_mime(self):
        item = self._call_read_resource_handler(
            f"whatsapp://media/{self.chat_jid}/AUDIO_1"
        ).root.contents[0]
        self.assertEqual(item.mimeType, "audio/ogg")
        self.assertEqual(base64.b64decode(item.blob), self.audio_bytes)

    def test_read_resource_blocks_traversal_and_outside_store(self):
        bad_uris = [
            "whatsapp://media/..%2f..%2fetc/passwd",
            f"whatsapp://media/{self.chat_jid}/..%2fsecret",
            f"whatsapp://media/a/b/c",
            f"whatsapp://media/{self.chat_jid}/%2e%2e",
        ]
        for uri in bad_uris:
            with self.assertRaises(Exception):
                self._call_read_resource_handler(uri)

        with patch.object(main, "whatsapp_download_media", return_value=self.outside_file.name):
            with self.assertRaises(Exception):
                self._call_read_resource_handler(f"whatsapp://media/{self.chat_jid}/{self.msg_id_1}")

    def test_download_media_return_base64_for_stl(self):
        res = main.download_media(
            message_id=self.msg_id_1,
            chat_jid=self.chat_jid,
            inline=True,
            return_base64=True,
        )
        self.assertIsInstance(res, dict)
        self.assertTrue(res["success"])
        self.assertEqual(res["mime_type"], "model/stl")
        self.assertEqual(res["size_bytes"], 291184)
        self.assertEqual(res["sha256"], self.stl_1_sha)
        self.assertNotIn("audio_base64", res)
        decoded = base64.b64decode(res["data_base64"])
        self.assertEqual(decoded, self.stl_1_bytes)

    def test_download_media_return_base64_audio_backcompat(self):
        res = main.download_media(
            message_id="AUDIO_1",
            chat_jid=self.chat_jid,
            inline=False,
            transcribe=False,
            return_base64=True,
        )
        self.assertTrue(res["success"])
        self.assertEqual(res["data_base64"], res["audio_base64"])
        self.assertEqual(res["sha256"], self.audio_sha)
        self.assertEqual(base64.b64decode(res["data_base64"]), self.audio_bytes)

    def test_download_media_base64_over_cap(self):
        with patch.object(main, "MAX_INLINE_BASE64_BYTES", 1024):
            res = main.download_media(
                message_id=self.msg_id_1,
                chat_jid=self.chat_jid,
                inline=False,
                return_base64=True,
            )
        self.assertTrue(res["success"])
        self.assertNotIn("data_base64", res)
        self.assertIn("data_base64_error", res)
        self.assertEqual(res["sha256"], self.stl_1_sha)

    def test_read_media_chunk_reassembly_and_validation(self):
        chunks = []
        offset = 0
        sha_from_first = None
        while True:
            part = main.read_media_chunk(
                message_id=self.msg_id_2,
                chat_jid=self.chat_jid,
                offset=offset,
                length=100000,
            )
            self.assertTrue(part["success"])
            if offset == 0:
                sha_from_first = part["sha256"]
            raw = base64.b64decode(part["data_base64"])
            self.assertEqual(len(raw), part["bytes_read"])
            self.assertEqual(hashlib.sha256(raw).hexdigest(), part["chunk_sha256"])
            chunks.append(raw)
            offset = part["next_offset"]
            if part["eof"]:
                break

        assembled = b"".join(chunks)
        self.assertEqual(len(assembled), 328684)
        self.assertEqual(hashlib.sha256(assembled).hexdigest(), self.stl_2_sha)
        self.assertEqual(sha_from_first, self.stl_2_sha)

        # EOF read at exact size_bytes succeeds with 0 bytes
        eof_res = main.read_media_chunk(self.msg_id_2, self.chat_jid, offset=328684, length=100)
        self.assertTrue(eof_res["success"])
        self.assertEqual(eof_res["bytes_read"], 0)
        self.assertTrue(eof_res["eof"])

        # Validation failures
        self.assertFalse(main.read_media_chunk(self.msg_id_2, self.chat_jid, offset=-1)["success"])
        self.assertFalse(main.read_media_chunk(self.msg_id_2, self.chat_jid, offset=0, length=0)["success"])
        self.assertFalse(main.read_media_chunk(self.msg_id_2, self.chat_jid, offset=999999)["success"])
        self.assertFalse(main.read_media_chunk("../bad", self.chat_jid)["success"])

    def test_download_media_registers_listed_resource_with_lru_cap(self):
        with patch.object(main, "MAX_LISTED_RESOURCES", 2):
            main.download_media(self.msg_id_1, self.chat_jid, inline=False)
            main.download_media(self.msg_id_2, self.chat_jid, inline=False)
            listed = asyncio.run(main.mcp.list_resources())
            by_uri = {str(r.uri): r for r in listed}
            uri1 = f"whatsapp://media/{self.chat_jid}/{self.msg_id_1}"
            uri2 = f"whatsapp://media/{self.chat_jid}/{self.msg_id_2}"
            self.assertIn(uri1, by_uri)
            self.assertIn(uri2, by_uri)
            self.assertEqual(by_uri[uri1].mimeType, "model/stl")
            self.assertEqual(by_uri[uri2].mimeType, "model/stl")

            # Adding a 3rd evicts the oldest (msg_id_1)
            main.download_media("AUDIO_1", self.chat_jid, inline=False, transcribe=False)
            listed_after = asyncio.run(main.mcp.list_resources())
            uris_after = {str(r.uri) for r in listed_after}
            self.assertNotIn(uri1, uris_after)
            self.assertIn(uri2, uris_after)
            self.assertIn(f"whatsapp://media/{self.chat_jid}/AUDIO_1", uris_after)


if __name__ == "__main__":
    unittest.main()
