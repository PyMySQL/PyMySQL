import configparser


class Parser(configparser.RawConfigParser):
    def __init__(self, **kwargs):
        kwargs["allow_no_value"] = True
        configparser.RawConfigParser.__init__(self, **kwargs)

    def __remove_quotes(self, value):
        quotes = ["'", '"']
        for quote in quotes:
            if len(value) >= 2 and value[0] == value[-1] == quote:
                return value[1:-1]
        return value

    def optionxform(self, key):
        return key.lower().replace("_", "-")

    def get(self, section, option, **kwargs):
        value = configparser.RawConfigParser.get(self, section, option, **kwargs)
        # Options without a value (e.g. ``skip-slave-start``) and
        # non-string fallbacks are returned as-is.
        if not isinstance(value, str):
            return value
        return self.__remove_quotes(value)
