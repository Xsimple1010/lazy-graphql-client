use lazy_graphql_macros::gql_operations;

// Scalars customizados do schema: o nome do alias precisa ser igual ao do scalar.
// (`ID` já é tratado pelo graphql_client.)
pub type DateTime = chrono::DateTime<chrono::Utc>;

gql_operations!(
    "examples/common/graphql/queries",
    "examples/common/graphql/schema.graphql"
);
gql_operations!(
    "examples/common/graphql/mutations",
    "examples/common/graphql/schema.graphql"
);
gql_operations!(
    "examples/common/graphql/subscriptions",
    "examples/common/graphql/schema.graphql"
);