//! Keep the terms stored by Tantivy 0.26.2 when a newer Tantivy uses a different stemmer.

use rust_stemmers::{Algorithm, Stemmer};
use tantivy::tokenizer::{
    LowerCaser, RemoveLongFilter, SimpleTokenizer, TextAnalyzer, Token, TokenFilter, TokenStream,
    Tokenizer,
};

pub(super) fn english() -> TextAnalyzer {
    TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(RemoveLongFilter::limit(40))
        .filter(LowerCaser)
        .filter(Snowball(Algorithm::English))
        .build()
}

pub(super) fn russian() -> TextAnalyzer {
    // Do not add en_stem's 40-byte filter here: Cyrillic letters use two bytes.
    TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(LowerCaser)
        .filter(super::RussianYoToYeFilter)
        .filter(Snowball(Algorithm::Russian))
        .build()
}

struct Snowball(Algorithm);

impl TokenFilter for Snowball {
    type Tokenizer<T: Tokenizer> = StemTokenizer<T>;

    fn transform<T: Tokenizer>(self, tokenizer: T) -> StemTokenizer<T> {
        StemTokenizer(tokenizer, self.0)
    }
}

#[derive(Clone)]
struct StemTokenizer<T>(T, Algorithm);

impl<T: Tokenizer> Tokenizer for StemTokenizer<T> {
    type TokenStream<'a> = StemTokens<T::TokenStream<'a>>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        StemTokens {
            tokens: self.0.token_stream(text),
            stemmer: Stemmer::create(self.1),
        }
    }
}

struct StemTokens<S> {
    tokens: S,
    stemmer: Stemmer,
}

impl<S: TokenStream> TokenStream for StemTokens<S> {
    fn advance(&mut self) -> bool {
        if !self.tokens.advance() {
            return false;
        }
        let text = &mut self.tokens.token_mut().text;
        let stem = self.stemmer.stem(text);
        if stem.as_ref() != text.as_str() {
            *text = stem.into_owned();
        }
        true
    }

    fn token(&self) -> &Token {
        self.tokens.token()
    }

    fn token_mut(&mut self) -> &mut Token {
        self.tokens.token_mut()
    }
}
