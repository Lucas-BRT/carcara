UPDATE quota_samples SET window_name = '5h' WHERE lower(trim(window_name)) IN ('300m', '5hr', '5hours');
UPDATE quota_samples SET window_name = 'weekly' WHERE lower(trim(window_name)) IN ('10080m', '7d', 'week');
