import zlib

import msgpack
import orjson
import pybase64


def re_encode_row(row: dict) -> dict:
    vendor_deals_data = msgpack.unpackb(pybase64.b64decode(row["vendor_deals"]))
    compressed_data = zlib.compress(orjson.dumps(vendor_deals_data))
    return {
        "entity_id": f"{row['account_id']}_{row['country_code']}",
        "event_ts": row["feature_timestamp"],
        "account_id": row["account_id"],
        "country_code": row["country_code"],
        "vendor_deals": compressed_data,
    }
