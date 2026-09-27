pub mod commands;
pub mod database;
pub mod schedule;
pub mod fuzzy;

use anyhow::Error;
use chrono::DateTime;
use chrono::Utc;
use std::sync::OnceLock;
use tokio::sync::Mutex;
use tokio::sync::broadcast;
use tokio::sync::mpsc;

use crate::database::Database;
use crate::database::LeaderboardEntry;

pub static DB: OnceLock<Mutex<Database>> = OnceLock::new();
pub static NEXT_MONTHLY_WIN: OnceLock<Mutex<DateTime<Utc>>> = OnceLock::new();
pub static NEXT_YEARLY_WIN: OnceLock<Mutex<DateTime<Utc>>> = OnceLock::new();
pub static CHAN_WRITER: OnceLock<mpsc::Sender<()>> = OnceLock::new();
pub static INTERACTION_WAKER: OnceLock<broadcast::Sender<InteractionWaker>> = OnceLock::new();
pub static INTERACTION_WAITER: OnceLock<broadcast::Receiver<InteractionWaker>> = OnceLock::new();

pub struct Data {}
type Context<'a> = poise::Context<'a, Data, Error>;

#[derive(Debug, Clone)]
pub struct InteractionWaker {
    id: String,
}

// Automatically keep monthly and yearly leaderboards
// Simple command to mark a book as completed
// Interface for old people

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum WinState {
    NotTime,
    MonthEnd {
        username: String,
        month: String,
        year: String,
        books_read: i64,
    },
    YearMonthEnd {
        year_winner: String,
        month_winner: String,
        month: String,
        year: String,
        month_books: i64,
        year_books: i64,
    },
}

pub fn make_leaderboard(entries: &[LeaderboardEntry]) -> String {
    let mut out = String::new();
    for (i, entry) in entries.iter().enumerate() {
        if i >= 10 {
            break;
        }

        let plural = if entry.books_read > 1 { "s" } else { "" };
        let prefix = if i == 0 {
            ":first_place:"
        } else if i == 1 {
            ":second_place:"
        } else if i == 2 {
            ":third_place:"
        } else {
            &format!("{}.", i + 1)
        };
        out.push_str(&format!(
            "{} **{}** — {} book{} read\n",
            prefix, entry.username, entry.books_read, plural
        ));
    }
    out
}

pub trait TitleCase {
    /// Allocates a new string which is the title-cased version of the input string according to the
    /// APA style guide
    fn title_case(&self) -> String;
}

impl<S: AsRef<str>> TitleCase for S {
    fn title_case(&self) -> String {
        let mut words: Vec<&str> = Vec::new();
        let input = self.as_ref().normalize();
        let mut start = 0;
        let mut i = 0;
        for c in input.chars() {
            if c.is_whitespace() || (!c.is_alphanumeric() && c != '\'') {
                let mut idxs = input.char_indices();
                let (a, _) = idxs.nth(start).unwrap();
                let (b, _) = idxs.nth(i - start - 1).unwrap();
                words.push(&input[a..b]);
                start = i;
            }
            i += 1;
        }
        words.push(&input[start..i]);

        let mut out = String::new();
        let mut first = true;
        let mut follows_colon = false;
        for word in words {
            let word = word.trim();
            if !first && word.chars().next().unwrap_or(' ').is_alphanumeric() {
                out.push(' ');
            }
            if word.chars().all(|c| c.is_ascii_uppercase()) {
                out.push_str(word);
            } else if first || follows_colon || !word.is_minor() {
                let mut chars = word.chars();
                let Some(hd) = chars.next() else {
                    continue;
                };
                let hd = hd.to_uppercase();
                let tail: String = chars.collect();
                out.push_str(&format!("{}{}", hd, tail.to_lowercase()));
            } else {
                out.push_str(&word.to_lowercase());
            }

            first = false;
            follows_colon = word == ":";
        }

        out
    }
}

pub trait IsMinor {
    fn is_minor(&self) -> bool;
}

impl<S: AsRef<str>> IsMinor for S {
    fn is_minor(&self) -> bool {
        let s = self.as_ref().to_lowercase();
        matches!(
            s.as_str(),
            "and"
                | "but"
                | "or"
                | "for"
                | "nor"
                | "the"
                | "a"
                | "an"
                | "in"
                | "on"
                | "at"
                | "by"
                | "off"
                | "per"
                | "up"
                | "via"
                | "if"
                | "so"
                | "yet"
                | "is"
                | "of"
        )
    }
}

pub trait Normalize {
    fn normalize(&self) -> String;
}

impl<S: AsRef<str>> Normalize for S {
    fn normalize(&self) -> String {
        self.as_ref()
            .to_owned()
            .replace("‘", "'")
            .replace("’", "'")
            .replace("“", "\"")
            .replace("”", "\"")
            .replace("\n", " ")
            .replace("\r", " ")
    }
}

pub trait IsCaps {
    fn is_capital(&self) -> bool;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn title_case() {
        let title = "the great in the escape: a great on the sea in blabbity off a dock";
        let expected = "The Great in the Escape: A Great on the Sea in Blabbity off a Dock";
        let actual = title.title_case();
        assert_eq!(actual, expected);
    }

    #[test]
    fn odd_characters() {
        let title = "Einstein’s Dream";
        let expected = "Einstein's Dream";
        let actual = title.normalize();
        assert_eq!(actual, expected);
    }

    #[test]
    fn contractions_dont_break_words() {
        let title = "einstein's dream";
        let expected = "Einstein's Dream";
        let actual = title.title_case();
        assert_eq!(actual, expected);
    }

    #[test]
    fn weird_spaces() {
        let title = "The Pluto Files: The Rise and Fall of America's Favorite Planet";
        let expected = "The Pluto Files: The Rise and Fall of America's Favorite Planet";
        let actual = title.title_case();
        assert_eq!(actual, expected);
    }

    #[test]
    fn weird_spaces_2() {
        let title = "You are Not Alone: Michael:\nThrough a Brother's Eyes";
        let expected = "You Are Not Alone: Michael: Through a Brother's Eyes";
        let actual = title.title_case();
        assert_eq!(actual, expected);
    }

    #[test]
    fn numbers() {
        let title = "fahrenheit 451";
        let expected = "Fahrenheit 451";
        let actual = title.title_case();
        assert_eq!(actual, expected);
    }

    #[test]
    fn all_caps() {
        let title = "ALL TO THE CAPS";
        let expected = "ALL TO THE CAPS";
        let actual = title.title_case();
        assert_eq!(actual, expected);
    }

    #[test]
    fn inconsistent() {
        let title = "Death Of the author";
        let expected = "Death of the Author";
        let actual = title.title_case();
        assert_eq!(actual, expected);
    }
}
