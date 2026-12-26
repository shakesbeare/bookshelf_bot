PRAGMA foreign_keys=off;

BEGIN TRANSACTION;

ALTER TABLE user_books_read RENAME TO user_books_read_old;

CREATE TABLE IF NOT EXISTS user_books_read (
    id INTEGER PRIMARY KEY NOT NULL,
    user_id INTEGER REFERENCES users NOT NULL,
    book_id INTEGER REFERENCES books NOT NULL,
    datetime TEXT DEFAULT CURRENT_TIMESTAMP NOT NULL
);

INSERT INTO user_books_read SELECT * FROM user_books_read_old;

COMMIT;

PRAGMA foreign_keys=on;
