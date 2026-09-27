use nucleo::{
    Config,
    pattern::{CaseMatching, Normalization, Pattern},
};

pub struct Matcher {
    needle: String,
}

impl Matcher {
    pub fn new(needle: String) -> Self {
        Self { needle }
    }

    pub fn find<'b>(&self, haystack: Vec<&'b str>) -> Option<Box<[&'b str]>> {
        let mut matcher = nucleo::Matcher::new(Config::DEFAULT);
        let matches: Vec<&str> = Pattern::parse(
            self.needle.as_str(),
            CaseMatching::Ignore,
            Normalization::Smart,
        )
        .match_list(haystack, &mut matcher)
        .iter()
        .map(|m| m.0)
        .collect();

        if matches.is_empty() {
            return None;
        }

        Some(matches.into_boxed_slice())
    }
}

pub struct ListFormatter<'a> {
    entries: Box<[&'a str]>,
    italicize_entries: bool,
    bullets: bool,
}

impl<'a> ListFormatter<'a> {
    pub fn new(entries: Box<[&'a str]>) -> Self {
        Self {
            entries,
            italicize_entries: false,
            bullets: false,
        }
    }

    pub fn italicize(&mut self, b: bool) -> &mut Self {
        self.italicize_entries = b;
        self
    }

    pub fn use_bullets(&mut self, b: bool) -> &mut Self {
        self.bullets = b;
        self
    }

    pub fn format(&self) -> String {
        let mut output = String::new();
        let mut first = true;
        for m in self.entries.iter() {
            let delimiter = if self.italicize_entries { "" } else { "*" };
            let line_start = if self.bullets { "-" } else { "" };
            output.push_str(&format!(
                "{} {}{}{} ",
                line_start,
                delimiter,
                m.trim_end(),
                delimiter
            ));

            if !first {
                output.push('\n');
            }
            first = false;
        }

        output
    }
}
