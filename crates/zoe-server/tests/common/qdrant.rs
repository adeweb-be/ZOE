//! The Qdrant of the tests.

/// The variable that gives the gRPC address of the Qdrant of the tests.
pub const VARIABLE: &str = "ZOE_TEST_QDRANT_URL";

/// Return the gRPC address of the Qdrant of the tests. Fail the test when
/// the variable is not set.
pub fn url() -> String {
    std::env::var(VARIABLE).unwrap_or_else(|_| {
        panic!(
            "{VARIABLE} is not set: start Qdrant with `just qdrant`, then run the tests with \
             {VARIABLE}=http://127.0.0.1:6334"
        )
    })
}
