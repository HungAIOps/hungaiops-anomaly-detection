from drain3 import TemplateMiner
from drain3.template_miner_config import TemplateMinerConfig
from log_miner.masking import load_masks


def test_masking_and_template_changes():
    config = TemplateMinerConfig()
    config.masking_instructions = load_masks(None)
    miner = TemplateMiner(config=config)
    masked = miner.masker.mask("10.0.3.7 550e8400-e29b-41d4-a716-446655440000 /var/log/app.log 42")
    assert "<IP>" in masked and "<UUID>" in masked and "<PATH>" in masked
    assert masked.endswith(" 42")
    first = miner.add_log_message("request failed because timeout")
    changed = miner.add_log_message("request failed because refused")
    assert first["change_type"] == "cluster_created"
    assert changed["change_type"] == "cluster_template_changed"
