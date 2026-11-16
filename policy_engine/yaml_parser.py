import yaml
from .schema import PolicyCreate

class YAMLParser:
    @staticmethod
    def parse(yaml_content: str) -> PolicyCreate:
        """
        Parses a YAML string into a PolicyCreate schema.
        """
        data = yaml.safe_load(yaml_content)
        return PolicyCreate(**data)
