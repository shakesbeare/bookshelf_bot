use anyhow::Context;
use anyhow::Result;
use chrono::prelude::*;
use serenity::all::GuildRef;
use sqlx::{Pool, Sqlite, sqlite::SqlitePoolOptions};

use crate::TitleCase as _;

#[derive(
    Debug,
    Default,
    Clone,
    Eq,
    PartialEq,
    serde::Serialize,
    serde::Deserialize,
    poise::ChoiceParameter,
)]
pub enum Since {
    #[default]
    Recent,
    Month,
    Year,
    Forever,
}

#[derive(Debug, Clone, Eq, PartialEq, serde::Serialize, serde::Deserialize, sqlx::FromRow)]
pub struct BookRead {
    pub username: String,
    pub title: String,
    pub datetime: String,
}

#[derive(Debug, Clone, Eq, PartialEq, serde::Serialize, serde::Deserialize, sqlx::FromRow)]
pub struct Book(pub String);

#[derive(Debug, Clone, Eq, PartialEq, serde::Serialize, serde::Deserialize, sqlx::FromRow)]
pub struct UserCount(pub i64);

#[derive(Debug, Clone, Eq, PartialEq, serde::Serialize, serde::Deserialize, sqlx::FromRow)]
pub struct User(pub String);

#[derive(Debug, Clone, Eq, PartialEq, serde::Serialize, serde::Deserialize, sqlx::FromRow)]
pub struct LeaderboardEntry {
    pub username: String,
    pub books_read: i64,
}

impl LeaderboardEntry {
    /// Updates the username
    pub fn replace_username(&mut self, guild: &GuildRef<'_>) {
        let Some(member) = guild.member_named(&self.username) else {
            return;
        };

        self.username = member.display_name().to_string();
    }
}

pub trait ReplaceUsernames {
    fn replace_usernames(&mut self, guild: &GuildRef<'_>);
}

impl ReplaceUsernames for Vec<LeaderboardEntry> {
    fn replace_usernames(&mut self, guild: &GuildRef<'_>) {
        for entry in self.iter_mut() {
            entry.replace_username(guild);
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq, serde::Serialize, serde::Deserialize, sqlx::FromRow)]
pub struct MonthWinner {
    pub username: String,
    pub month: String,
    pub year: String,
    pub books_read: i64,
}

#[derive(Debug, Clone, Eq, PartialEq, serde::Serialize, serde::Deserialize, sqlx::FromRow)]
pub struct YearWinner {
    pub username: String,
    pub year: String,
    pub books_read: i64,
}

#[derive(
    Debug,
    Clone,
    Eq,
    PartialEq,
    Ord,
    PartialOrd,
    Copy,
    serde::Serialize,
    serde::Deserialize,
    sqlx::FromRow,
)]
struct Integer64(i64);

impl Integer64 {
    pub fn into_inner(self) -> i64 {
        self.0
    }
}

#[derive(Debug)]
pub struct Database {
    pool: Pool<Sqlite>,
}

unsafe impl Send for Database {}
unsafe impl Sync for Database {}

impl Database {
    pub async fn try_init() -> Result<Self> {
        let pool = match std::path::Path::new("./bookshelf_database.db").exists() {
            true => {
                SqlitePoolOptions::new()
                    .max_connections(5)
                    .connect("sqlite://./bookshelf_database.db")
                    .await?
            }
            false => {
                let _ = std::fs::File::create("./bookshelf_database.db")?;
                SqlitePoolOptions::new()
                    .max_connections(5)
                    .connect("sqlite://./bookshelf_database.db")
                    .await?
            }
        };
        let mut db = Database { pool };
        db.ensure_tables().await?;
        Ok(db)
    }

    pub async fn ensure_tables(&mut self) -> Result<()> {
        sqlx::query(
            r#"
        PRAGMA foreign_keys = ON;

        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY NOT NULL,
            username TEXT KEY UNIQUE NOT NULL
        );

        CREATE TABLE IF NOT EXISTS books (
            id INTEGER PRIMARY KEY NOT NULL,
            title TEXT KEY UNIQUE NOT NULL
        );

        CREATE TABLE IF NOT EXISTS user_books_read (
            id INTEGER PRIMARY KEY NOT NULL,
            user_id INTEGER REFERENCES users NOT NULL,
            book_id INTEGER REFERENCES books NOT NULL,
            datetime TEXT DEFAULT CURRENT_TIMESTAMP NOT NULL,
            UNIQUE(user_id, book_id)
        );

        CREATE TABLE IF NOT EXISTS monthly_wins (
            id INTEGER PRIMARY KEY NOT NULL,
            user_id INTEGER REFERENCES users NOT NULL,
            month TEXT NOT NULL,
            year TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS yearly_wins (
            id INTEGER PRIMARY KEY NOT NULL,
            user_id INTEGER REFERENCES users NOT NULL,
            year TEXT NOT NULL
        );
        "#,
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Ensure a user with the given username exists in the database
    /// Returns the database id of the user
    pub async fn ensure_user<S: AsRef<str>>(&mut self, username: S) -> Result<i64> {
        sqlx::query(
            r#"
        INSERT OR IGNORE INTO users (username)
        VALUES ($1);
        "#,
        )
        .bind(username.as_ref())
        .execute(&self.pool)
        .await?;

        let id = sqlx::query_as::<_, Integer64>(
            r#"
            SELECT id
            FROM users
            WHERE username = $1;
            "#,
        )
        .bind(username.as_ref())
        .fetch_one(&self.pool)
        .await?;

        Ok(id.into_inner())
    }

    /// Ensure a book with the given title exists in the database
    /// Returns the database id of the book
    pub async fn ensure_book<S: AsRef<str>>(&mut self, title: S) -> Result<i64> {
        sqlx::query(
            r#"
        INSERT OR IGNORE INTO books (title)
        VALUES ($1);
        "#,
        )
        .bind(title.as_ref())
        .execute(&self.pool)
        .await?;

        let id = sqlx::query_as::<_, Integer64>(
            r#"
            SELECT id
            FROM books
            WHERE title = $1;
            "#,
        )
        .bind(title.as_ref())
        .fetch_one(&self.pool)
        .await?;

        Ok(id.into_inner())
    }

    /// Mark the given user as having read the given book
    /// User and book will be created if they do not yet exist
    /// Returns the number of books the user has read in total
    pub async fn user_read_book<S: AsRef<str>>(&mut self, username: S, title: S) -> Result<i64> {
        let user_id = self.ensure_user(&username).await?;
        let book_id = self.ensure_book(&title).await?;

        sqlx::query(
            r#"
            INSERT INTO user_books_read (user_id, book_id, datetime)
            VALUES ($1, $2, datetime('now', 'localtime'));
            "#,
        )
        .bind(user_id)
        .bind(book_id)
        .execute(&self.pool)
        .await?;

        let count = sqlx::query_as::<_, Integer64>(
            r#"
            SELECT COUNT(*) FROM user_books_read
            WHERE user_id = $1;
            "#,
        )
        .bind(user_id)
        .fetch_one(&self.pool)
        .await?
        .into_inner();

        Ok(count)
    }

    /// Remove the most recent reading of a book from the database for the given user
    pub async fn user_unread_book<S: AsRef<str>>(&mut self, username: S, title: S) -> Result<i64> {
        let user_id = self.ensure_user(&username).await?;
        let book_id = self.ensure_book(&title).await?;

        sqlx::query(
            r#"
            DELETE FROM user_books_read
            WHERE id IN (
                SELECT id FROM (
                    SELECT  * FROM user_books_read
                    WHERE user_id = $1 AND book_id = $2
                    ORDER BY datetime DESC
                    LIMIT 1
                )
            );
            "#,
        )
        .bind(user_id)
        .bind(book_id)
        .execute(&self.pool)
        .await?;

        let count = sqlx::query_as::<_, Integer64>(
            r#"
            SELECT COUNT(*) FROM user_books_read
            WHERE user_id = $1;
            "#,
        )
        .bind(user_id)
        .fetch_one(&self.pool)
        .await?
        .into_inner();

        Ok(count)
    }

    /// Returns a list of all books in the database
    pub async fn all_books(&self) -> Result<Vec<Book>> {
        let list: Vec<Book> = sqlx::query_as::<_, Book>(
            r#"
            SELECT title FROM books;
            "#
            .to_string()
            .as_str(),
        )
        .fetch_all(&self.pool)
        .await?;

        let list = list.to_vec();

        Ok(list)
    }

    /// Returns the details of the book which is read by the given user
    pub async fn book_read_by<S: AsRef<str>>(&mut self, username: S, title: S) -> Result<BookRead> {
        let user_id = self.ensure_user(&username).await?;
        let book_id = self.ensure_book(&title).await?;
        let book: BookRead = sqlx::query_as::<_, BookRead>(
            r#"SELECT books.title, B.datetime, B.username FROM books
            INNER JOIN (
                SELECT user_books_read.book_id, user_books_read.datetime, users.username FROM user_books_read
                INNER JOIN users ON users.id = user_books_read.user_id
                WHERE users.id = $1
            ) AS B ON books.id = B.book_id
            WHERE B.book_id = $2;"#,
        )
        .bind(user_id)
        .bind(book_id)
        .fetch_one(&self.pool)
        .await?;

        Ok(book)
    }

    /// Returns the count of users who have read the given book
    pub async fn count_reads<S: AsRef<str>>(&mut self, title: S) -> Result<UserCount> {
        let book_id = self.ensure_book(&title).await?;
        let count: UserCount = sqlx::query_as::<_, UserCount>(
            r#"SELECT COUNT(*) FROM user_books_read
            WHERE book_id = $1;
            "#,
        )
        .bind(book_id)
        .fetch_one(&self.pool)
        .await?;

        Ok(count)
    }

    /// Return a list of all users who have read the given book
    pub async fn who_read<S: AsRef<str>>(&mut self, title: S) -> Result<Vec<User>> {
        let book_id = self.ensure_book(&title).await?;
        let users: Vec<User> = sqlx::query_as::<_, User>(
            r#"SELECT users.username FROM user_books_read
            INNER JOIN users ON users.id = user_books_read.user_id
            WHERE book_id = $1;
            "#,
        )
        .bind(book_id)
        .fetch_all(&self.pool)
        .await?;

        Ok(users)
    }

    /// Update all books in the database to use title case
    pub async fn title_case_all_books(&mut self) -> Result<()> {
        let books = self.all_books().await?;
        for book in books {
            let new_title = book.0.title_case();
            if let Err(e) = self.change_title(&book.0, new_title).await {
                tracing::error!("Failed to change title of {}: {e}", book.0);
                continue;
            }
        }

        Ok(())
    }

    /// Change the title of a book entry
    /// Warning: This will change the read history of anyone who has read this book. This should
    /// only be used to fix typos or formatting
    pub async fn change_title<S: AsRef<str>, A: AsRef<str>>(
        &mut self,
        title: S,
        new_title: A,
    ) -> Result<()> {
        let book_id = self.ensure_book(title.as_ref()).await?;
        sqlx::query(r#"UPDATE books SET title = $1 WHERE id = $2"#)
            .bind(new_title.as_ref())
            .bind(book_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Updates a book read entry
    pub async fn update_book_read(&mut self, book_read: BookRead, new: BookRead) -> Result<()> {
        let user_id = self.ensure_user(&book_read.username).await?;
        let book_id = self.ensure_book(&book_read.title).await?;
        let new_book_id = self.ensure_book(&new.title).await?;

        if book_id != new_book_id {
            sqlx::query(
                r#"INSERT INTO user_books_read (user_id, book_id, datetime)
                VALUES ($1, $2, $3);"#,
            )
            .bind(user_id)
            .bind(new_book_id)
            .bind(new.datetime)
            .execute(&self.pool)
            .await?;

            sqlx::query(
                r#"DELETE FROM user_books_read
                WHERE user_id = $1 AND book_id = $2"#,
            )
            .bind(user_id)
            .bind(book_id)
            .execute(&self.pool)
            .await?;
        } else {
            sqlx::query(
                r#"UPDATE user_books_read
                SET datetime = $3
                WHERE user_id = $1 AND book_id = $2;"#,
            )
            .bind(user_id)
            .bind(book_id)
            .bind(new.datetime)
            .execute(&self.pool)
            .await?;
        }

        Ok(())
    }

    /// Returns a Vec of the titles of books read by thegiven user
    pub async fn books_read_by<S: AsRef<str>>(
        &mut self,
        username: S,
        since: Since,
    ) -> Result<Vec<BookRead>> {
        let user_id = self.ensure_user(&username).await?;
        let since_clause = match since {
            Since::Month => {
                "AND date(user_books_read.datetime) >= date('now', '-24 hours', 'start of month', '+16 hours')"
            }
            Since::Year => {
                "AND date(user_books_read.datetime) >= date('now', '-24 hours', 'start of year', '+16 hours')"
            }
            Since::Recent => "AND date(user_books_read.datetime) >= date('now', '-60 days')",
            Since::Forever => "",
        };
        let list: Vec<BookRead> = sqlx::query_as::<_, BookRead>(
            format!(
                r#"
            SELECT books.title, B.datetime, B.username FROM books
            INNER JOIN (
                SELECT user_books_read.book_id, user_books_read.datetime, users.username FROM user_books_read 
                INNER JOIN users ON users.id = user_books_read.user_id
                WHERE users.id = $1 {}
            ) AS B ON books.id = B.book_id;
            "#,
                since_clause
            )
            .as_str(),
        )
        .bind(user_id)
        .fetch_all(&self.pool)
        .await?;

        let list = list.to_vec();

        Ok(list)
    }

    /// Returns the number of books the given user has read
    pub async fn count_books_read<S: AsRef<str>>(&mut self, username: S) -> Result<i64> {
        let user_id = self.ensure_user(&username).await?;
        let count = sqlx::query_as::<_, Integer64>(
            r#"
            SELECT COUNT(*) FROM user_books_read
            WHERE user_id = $1;
            "#,
        )
        .bind(user_id)
        .fetch_one(&self.pool)
        .await?
        .into_inner();

        Ok(count)
    }

    /// Returns the number of users who have read the given book
    pub async fn count_users_read<S: AsRef<str>>(&mut self, title: S) -> Result<i64> {
        let book_id = self.ensure_book(&title).await?;
        let count = sqlx::query_as::<_, Integer64>(
            r#"
            SELECT COUNT(*) FROM user_books_read
            WHERE book_id = $1;
            "#,
        )
        .bind(book_id)
        .fetch_one(&self.pool)
        .await?
        .into_inner();

        Ok(count)
    }

    /// Removes all books with no readers in the from the database
    pub async fn cleanup_unread_books(&mut self) -> Result<()> {
        let books = self.all_books().await?;
        for book in books {
            let count = self.count_users_read(&book.0).await?;
            if count < 1 {
                sqlx::query(r#"DELETE FROM BOOKS WHERE title = $1"#)
                    .bind(book.0)
                    .execute(&self.pool)
                    .await?;
            }
        }

        Ok(())
    }

    /// Returns the leaderboard for this month, sorted descending
    pub async fn monthly_leaderboard(&self) -> Result<Vec<LeaderboardEntry>> {
        let mut leaderboard: Vec<LeaderboardEntry> = sqlx::query_as(
            r#"
            SELECT DISTINCT users.username, (
                SELECT COUNT(*) FROM user_books_read
                WHERE user_id = users.id AND date(user_books_read.datetime) >= date('now', '-24 hours', 'start of month', '+16 hours')
            ) AS books_read
            FROM users
            INNER JOIN user_books_read ON users.id = user_books_read.user_id
            WHERE date(user_books_read.datetime) >= date('now', '-24 hours', 'start of month', '+16 hours');
            "#,
        )
        .fetch_all(&self.pool)
        .await?;

        leaderboard.sort_by_key(|b| std::cmp::Reverse(b.books_read));

        Ok(leaderboard)
    }

    /// Returns the leaderboard for this year, sorted descending
    pub async fn yearly_leaderboard(&self) -> Result<Vec<LeaderboardEntry>> {
        let mut leaderboard: Vec<LeaderboardEntry> = sqlx::query_as(
            r#"
            SELECT DISTINCT users.username, (
                SELECT COUNT(*) FROM user_books_read
                WHERE user_id = users.id AND date(user_books_read.datetime) >= date('now', '-24 hours', 'start of year', '+16 hours')
            ) AS books_read
            FROM users
            INNER JOIN user_books_read ON users.id = user_books_read.user_id
            WHERE date(user_books_read.datetime) >= date('now', '-24 hours', 'start of year', '+16 hours');
            "#,
        )
        .fetch_all(&self.pool)
        .await?;

        leaderboard.sort_by_key(|b| std::cmp::Reverse(b.books_read));

        Ok(leaderboard)
    }

    pub async fn win_month(&mut self) -> Result<MonthWinner> {
        let board = self.monthly_leaderboard().await?;
        let winner = board.first().context("No leaderboard entries")?;
        let winner_id = self.ensure_user(&winner.username).await?;
        let now = Utc::now();
        let month: Month = Month::try_from(u8::try_from(now.month())?)?;
        let year = if month == Month::December {
            Utc::now().year() - 1
        } else {
            Utc::now().year()
        };

        sqlx::query(
            r#"
            INSERT INTO monthly_wins (user_id, month, year)
            VALUES ($1, $2, $3);
        "#,
        )
        .bind(winner_id)
        .bind(month.name())
        .bind(year)
        .execute(&self.pool)
        .await?;

        Ok(MonthWinner {
            username: winner.username.clone(),
            month: month.name().to_string(),
            year: year.to_string(),
            books_read: winner.books_read,
        })
    }

    pub async fn win_year(&mut self) -> Result<YearWinner> {
        let board = self.yearly_leaderboard().await?;
        let winner = board.first().context("No leaderboard entries")?;
        let winner_id = self.ensure_user(&winner.username).await?;
        let year = chrono::Utc::now().year() - 1;

        sqlx::query(
            r#"
            INSERT INTO yearly_wins (user_id, year)
            VALUES ($1, $2);
        "#,
        )
        .bind(winner_id)
        .bind(year)
        .execute(&self.pool)
        .await?;

        Ok(YearWinner {
            username: winner.username.clone(),
            year: year.to_string(),
            books_read: winner.books_read,
        })
    }
}
