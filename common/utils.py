import os

def load_schema(schema_name):
    """Load Avro schema from the schemas directory."""
    schema_path = os.path.join(
        os.path.dirname(__file__), 
        "schemas", 
        f"{schema_name}.avsc"
    )
    with open(schema_path, "r") as f:
        return f.read()

