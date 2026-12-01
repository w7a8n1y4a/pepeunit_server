ALTER TABLE n_last_entry MODIFY SETTING non_replicated_deduplication_window = 1000;
ALTER TABLE window_entry MODIFY SETTING non_replicated_deduplication_window = 1000;
ALTER TABLE aggregation_entry MODIFY SETTING non_replicated_deduplication_window = 1000;
