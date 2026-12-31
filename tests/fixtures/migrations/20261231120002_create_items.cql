-- Fixture migration 2
CREATE TABLE IF NOT EXISTS macro_test.items (
    id int PRIMARY KEY,
    note text
) WITH comment = 'contains; semicolon';
