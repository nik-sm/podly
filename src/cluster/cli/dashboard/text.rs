//! Wrap dashboard text by visible columns. Only job logs can request styles.
//! Never copy terminal control sequences from a job to the user's terminal.
use std::fmt::Write as _;

use anstyle_parse::{Params, ParamsIter, Parser, Perform};
use clap::builder::styling::{Ansi256Color, Color, Effects, RgbColor, Style};
use unicode_width::UnicodeWidthChar;

use crate::output::plain_char;

pub(super) fn wrap(text: &str, width: usize) -> Vec<String> {
    let mut rows = Rows { width, ..Default::default() };
    for ch in text.chars() {
        rows.print(ch);
    }
    rows.end_row();
    rows.lines
}

pub(super) fn log_rows(text: &str, width: usize, color: bool) -> Vec<String> {
    let mut rows = Rows { width, color, ..Default::default() };
    for line in text.lines() {
        // Carry style across lines, but never let an unfinished escape consume the next line.
        let mut parser: Parser = Parser::default();
        for byte in line.bytes() {
            parser.advance(&mut rows, byte);
        }
        rows.end_row();
    }
    rows.lines
}

#[derive(Default)]
struct Rows {
    width: usize,
    used: usize,
    lines: Vec<String>,
    line: String,
    color: bool,
    style: Style,
    shown: Style,
}

impl Rows {
    fn show(&mut self, style: Style) {
        if self.shown != style {
            let _ = write!(self.line, "{:#}{style}", self.shown);
            self.shown = style;
        }
    }

    fn end_row(&mut self) {
        // A wrapped or scrolled row may be the first or last one on screen.
        self.show(Style::new());
        self.lines.push(std::mem::take(&mut self.line));
        self.used = 0;
    }
}

impl Perform for Rows {
    fn print(&mut self, ch: char) {
        let ch = plain_char(ch);
        let columns = ch.width().unwrap_or(0);
        if self.used > 0 && self.used + columns > self.width {
            self.end_row();
        }
        self.show(self.style);
        self.line.push(ch);
        self.used += columns;
    }

    fn execute(&mut self, _: u8) {
        self.print(' ');
    }

    fn csi_dispatch(&mut self, params: &Params, intermediates: &[u8], ignore: bool, action: u8) {
        if self.color
            && action == b'm'
            && intermediates.is_empty()
            && !ignore
            && let Some(style) = sgr(self.style, params)
        {
            self.style = style;
        }
    }
}

/// Interpret only the supported Select Graphic Rendition parameters.
fn sgr(mut style: Style, params: &Params) -> Option<Style> {
    let mut params = params.iter();
    while let Some(param) = params.next() {
        style = match *param {
            [0] => Style::new(),
            [1] => style.bold(),
            [2] => style.dimmed(),
            [3] => style.italic(),
            [4] => style.underline(),
            [22] => style - (Effects::BOLD | Effects::DIMMED),
            [23] => style - Effects::ITALIC,
            [24] => style - Effects::UNDERLINE,
            [39] => style.fg_color(None),
            [49] => style.bg_color(None),
            [code @ (30..=37 | 40..=47 | 90..=97 | 100..=107)] => {
                let index = code % 10 + if code >= 90 { 8 } else { 0 };
                let color = Ansi256Color(u8::try_from(index).ok()?).into_ansi()?.into();
                if matches!(code, 30..=37 | 90..=97) {
                    style.fg_color(Some(color))
                } else {
                    style.bg_color(Some(color))
                }
            }
            [code @ (38 | 48 | 58), ref values @ ..] => {
                let color = extended_color(values, &mut params)?;
                match code {
                    38 => style.fg_color(Some(color)),
                    48 => style.bg_color(Some(color)),
                    // Consume unsupported underline colors so their components aren't effects.
                    _ => style,
                }
            }
            _ => style,
        };
    }
    Some(style)
}

/// Semicolon-delimited colors use subsequent parameters. Colon-delimited
/// colors use subparameters, with an optional empty color space for RGB.
fn extended_color(values: &[u16], params: &mut ParamsIter<'_>) -> Option<Color> {
    let mut next = || match *params.next()? {
        [value] => Some(value),
        _ => None,
    };
    let indexed = |n| u8::try_from(n).ok().map(|index| Ansi256Color(index).into());
    let (r, g, b) = match *values {
        [] => match next()? {
            5 => return indexed(next()?),
            2 => (next()?, next()?, next()?),
            _ => return None,
        },
        [5, index] => return indexed(index),
        [2, r, g, b] | [2, 0, r, g, b] => (r, g, b),
        _ => return None,
    };
    Some(RgbColor(r.try_into().ok()?, g.try_into().ok()?, b.try_into().ok()?).into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_logs_and_no_color_have_the_same_layout() {
        let plain = "hello\tworld\r\n\n漢字test\n";
        let colored = "\x1b[1;31mhello\tworld\r\n\n漢字\x1b[0mtest\n";
        let expected = ["hello", " worl", "d", "", "漢字t", "est"];
        assert_eq!(log_rows(plain, 5, true), expected);
        assert_eq!(log_rows(colored, 5, false), expected);
        // The styling exception only applies to logs, never a field or a path.
        assert_eq!(wrap("\x1b[31mred", 20), [" [31mred"]);
    }

    #[test]
    fn any_visible_row_can_stand_alone_when_scrolling() {
        let text = "\x1b[31m漢字a\nbc\x1b[0mde\n\x1b[32mgreen";
        assert_eq!(
            log_rows(text, 4, true),
            [
                "\x1b[31m漢字\x1b[0m",
                "\x1b[31ma\x1b[0m",
                "\x1b[31mbc\x1b[0mde",
                "\x1b[32mgree\x1b[0m",
                "\x1b[32mn\x1b[0m",
            ]
        );
    }

    #[test]
    fn effects_and_colors_have_independent_resets() {
        let text = "\x1b[1;2;3;4;94;103mA\x1b[22;23;39mB\x1b[24;49mC\x1b[37;40mD\x1b[mE";
        let bright = Style::new().bold().dimmed().italic().underline();
        assert_eq!(
            log_rows(text, 80, true),
            [format!("{bright}\x1b[94m\x1b[103mA\x1b[0m\x1b[4m\x1b[103mB\x1b[0mC\x1b[37m\x1b[40mD\x1b[0mE")]
        );
    }

    #[test]
    fn palette_and_rgb_components_are_colors_not_effects() {
        let expected = ["\x1b[38;5;196m\x1b[48;2;0;1;255mred\x1b[0m", "\x1b[38;2;1;2;3m\x1b[48;5;4mblue\x1b[0m"];
        for text in [
            "\x1b[38;5;196;48;2;0;1;255mred\n\x1b[38;2;1;2;3;48;5;4mblue",
            "\x1b[38:5:196;48:2::0:1:255mred\n\x1b[38:2:1:2:3;48:5:4mblue",
        ] {
            assert_eq!(log_rows(text, 80, true), expected);
        }
    }

    #[test]
    fn only_supported_styles_reach_the_terminal() {
        let text = concat!(
            "\x1b[2J\x1b[H\x1b[?25l\x1b[5;7;8;9;58;2;1;2;3mvisible",
            "\x1b]0;title\x07\x1b]8;;https://example.org\x1b\\link\x1b]8;;\x1b\\",
            "\x1b[?31m\x1b[38;5;256m\x1b[38;2;1;2mend\u{202e}\u{9b}tail",
            "\x1b[31\nnext\x1b]unfinished\nlast"
        );
        for color in [false, true] {
            assert_eq!(log_rows(text, 100, color), ["visiblelinkend  tail", "next", "last"]);
        }
    }
}
