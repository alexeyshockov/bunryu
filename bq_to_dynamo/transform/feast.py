from datetime import datetime

from feast.infra.online_stores.helpers import compute_entity_id
from feast.protos.feast.types.EntityKey_pb2 import EntityKey
from feast.protos.feast.types.Value_pb2 import Value
from pydantic import BaseModel


class FeastFeature(BaseModel):
    dtype: str = "STRING"  # "STRING", "INT32_LIST", etc. (see ValueType enum in Feast)


class FeastTransform(BaseModel):
    entity_key: list[str]  # field names for composite entity_id
    features: dict[str, FeastFeature | None]
    entity_key_serialization_version: int = 2


class FeastTransformer:
    def __init__(self, config: dict):
        self.config = FeastTransform(**config)
        self.run_timestamp = datetime.now().isoformat()

    def encode_row(self, row: dict) -> dict:
        entity_key = EntityKey()
        for key in self.config.entity_key:
            entity_key.join_keys.append(key)
            entity_key.entity_values.append(_value_to_feast(row[key]))

        entity_id = compute_entity_id(entity_key, self.config.entity_key_serialization_version)

        values = {}
        for feature_name in self.config.features.keys():
            values[feature_name] = _value_to_feast(row[feature_name]).SerializeToString()

        return {
            "entity_id": entity_id,
            "event_ts": row["feature_timestamp"] if "feature_timestamp" in row else self.run_timestamp,
            "values": values,
        }


def _value_to_feast(value) -> Value:
    feast_value = Value()
    if isinstance(value, str):
        feast_value.string_val = value
    elif isinstance(value, int):
        feast_value.int64_val = value
    else:
        raise ValueError(f"Unsupported value type: {type(value)}")
    return feast_value
