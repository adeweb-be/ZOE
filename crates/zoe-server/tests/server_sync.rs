//! `Server` is `Sync`. The fuzz target `handshake` keeps the server in a
//! static, which needs it. This test does not compile when a field of the
//! server is not `Sync`.

use zoe_server::serve::Server;

fn assert_sync<T: Sync>() {}

#[test]
fn the_server_is_sync() {
    assert_sync::<Server>();
}
