-- Fixture migration 1
CREATE KEYSPACE IF NOT EXISTS macro_test
WITH REPLICATION = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1};
