from config.config import load_config


def test_config_loading():
    config = load_config()

    assert "env" in config
    assert "ui" in config
    assert "lang" in config


def test_languages():
    config = load_config()

    assert "it" in config["lang"]
    assert "en" in config["lang"]


def test_translation_keys():
    config = load_config()

    it_keys = set(config["lang"]["it"].keys())
    en_keys = set(config["lang"]["en"].keys())

    assert it_keys == en_keys
