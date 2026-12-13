import json
import unittest
import io

from scripts.compare_my_metadata import parse_api_payload, compare_text_values, text_info, iter_json_array, build_field_comparison


class ParserTests(unittest.TestCase):
    def test_xssi_and_primary_metadata(self):
        extension_id = "fhlfkgigokjklmpkfcmaelpkahalndpi"
        row = [
            extension_id, "ToltekLive", "Yavuz coşar", "icon-url", None, None,
            "ToltekLive Chrome Eklentisi", [], 0, "ext/7-productivity", "Productivity",
            "https://example.test/extension", 4.5,
        ]
        manifest = {
            "name": "ToltekLive", "description": "ToltekLive Chrome Eklentisi",
            "version": "1.6", "manifest_version": 2, "minimum_chrome_version": "34",
        }
        detail = [row, "ToltekLive Screen Sharing Plugin", None, "", "2", "", "1.6",
                  "December 21, 2019", ["Türkçe"], [json.dumps(manifest)]]
        payload = [[ ["versionresponse", "20210820"], ["getitemdetailresponse", detail] ]]
        raw = (")]}'\n" + json.dumps(payload, ensure_ascii=False)
        ).encode("utf-8")

        result, status = parse_api_payload(raw, extension_id)
        self.assertEqual(status, "ok")
        self.assertEqual(result["name"], "ToltekLive")
        self.assertEqual(result["short_description"]["preview"], "ToltekLive Chrome Eklentisi")
        self.assertEqual(result["full_description"]["preview"], "ToltekLive Screen Sharing Plugin")
        self.assertEqual(result["manifest"]["minimum_chrome_version"], "34")

    def test_null_and_empty_are_both_empty_text_but_distinct_types(self):
        self.assertEqual(compare_text_values(None, ""), "both_empty")
        self.assertEqual(text_info(None)["value_type"], "null")
        self.assertEqual(text_info("")["value_type"], "empty_string")

    def test_normalized_equal(self):
        self.assertEqual(compare_text_values("hello\n world", "hello world"), "equal")

    def test_streams_json_array_records(self):
        data = b' [ {"id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}, {"id":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"} ] '
        records = list(iter_json_array(io.BytesIO(data), "sample.json"))
        self.assertEqual(len(records), 2)
        self.assertEqual(records[1]["id"], "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")

    def test_comparison_maps_old_and_new_description_fields(self):
        user = {
            "name": "Extension", "autor": "Author", "version": "1.0",
            "shortDesc": text_info("Short"), "descLocale": text_info("Old full"),
            "desc": text_info("New full"),
        }
        api = {
            "name": "Extension", "author": "Author", "version": "1.0",
            "short_description": text_info("Short"),
            "full_description": text_info("Old full"),
        }
        statuses, _ = build_field_comparison(user, api)
        self.assertEqual(statuses["name"], "equal")
        self.assertEqual(statuses["shortDesc_vs_api_short"], "equal")
        self.assertEqual(statuses["descLocale_vs_api_full"], "equal")
        self.assertEqual(statuses["desc_vs_api_full"], "different_text")


if __name__ == "__main__":
    unittest.main()
