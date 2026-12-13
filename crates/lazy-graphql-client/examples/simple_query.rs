//! Caso de uso: empréstimo de livros em uma biblioteca (API fictícia).
//!
//! 1. Lista os livros disponíveis e os empréstimos atrasados (uma requisição).
//! 2. Assina os eventos de empréstimo/devolução.
//! 3. Empresta o primeiro livro disponível e depois o devolve.
//!
//! `cargo run --example library`
//!
//! Variáveis de ambiente opcionais: `GQL_URL` e `GQL_TOKEN`.


use lazy_graphql_client::{GqlClient, StreamExt};
use lazy_graphql_client::client::Error;
use crate::common::ops;
use crate::common::ops::{create_loan, library_overview, loan_events, return_book};
use crate::common::ops::loan_events::LoanEventsLoanEvents;

mod common;

#[tokio::main]
async fn main() -> Result<(), Error> {
    let url = std::env::var("GQL_URL").unwrap_or_else(|_| "http://localhost:4000/graphql".into());

    let mut client = GqlClient::new(url);
    if let Ok(token) = std::env::var("GQL_TOKEN") {
        client = client.with_static_token(token);
    }

    // 1. Duas root fields em uma única query
    let overview = ops::library_overview(
        &client,
        library_overview::Variables {
            filter: Some(library_overview::BookFilter {
                search: None,
                status: Some(library_overview::BookStatus::AVAILABLE),
            }),
            page: 1,
            per_page: 10,
        },
    )
        .await?;

    println!("livros disponíveis: {}", overview.books.total);
    for b in &overview.books.items {
        println!("  {} - {} ({})", b.id, b.title, b.author);
    }
    for l in &overview.overdue_loans {
        println!("atrasado: {} com {}", l.book.title, l.member.name);
    }

    let Some(book) = overview.books.items.first() else {
        println!("nenhum livro disponível");
        return Ok(());
    };

    // 2. Assina antes de criar o empréstimo, para não perder o evento
    let mut events = ops::loan_events(&client, loan_events::Variables {}).await?;

    // 3. Mutations
    let loan = ops::create_loan(
        &client,
        create_loan::Variables {
            input: create_loan::NewLoanInput {
                book_id: book.id.clone(),
                member_id: "member-1".into(),
                days: 14,
            },
        },
    )
        .await?
        .create_loan;

    println!(
        "{} pegou {} até {}",
        loan.member.name,
        loan.book.title,
        loan.due_at.format("%d/%m/%Y")
    );

    let returned = ops::return_book(&client, return_book::Variables { loan_id: loan.id })
        .await?
        .return_book;
    println!("devolvido: {} ({:?})", returned.title, returned.status);

    // Lê os dois eventos gerados acima e encerra
    for _ in 0..2 {
        let Some(event) = events.next().await else {
            break;
        };
        match event?.loan_events {
            LoanEventsLoanEvents::BookLoaned(e) => {
                println!("evento: {} emprestado", e.loan.book.title)
            }
            LoanEventsLoanEvents::BookReturned(e) => {
                println!("evento: {} devolvido em {}", e.book.title, e.returned_at)
            }
        }
    }

    Ok(())
}