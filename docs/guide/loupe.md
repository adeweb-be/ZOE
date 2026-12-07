# Loupe

Loupe is a desktop window that inspects a ZOE store. It opens a store folder read-only, or connects to a running `zoe serve` and only reads. It shows each object with its class, its state and its history, the difference between two revisions, and where the space of the store goes. The screens are the same for a folder and for a server.

No package of Loupe is published yet. You build and run it from the source, on Linux.

## Run Loupe

The tools of Loupe are in the `loupe` profile of the shell, not in the default shell (see [Install](install.md#get-the-source-and-the-shell)):

```sh
devenv --profile loupe shell -- just loupe
```

The recipe builds a release app into `target/loupe` and starts it. The recipes of Loupe need Linux: on macOS, the profile gives only the Tauri command line.

## Open a store

The buttons "Store folder" and "Server" pick the source.

Type the path of a store folder in the field "Store folder" and press "Open", or press "Browse". Loupe holds the lock of the store while the folder is open. So stop the Zope instance or the server first, or open a copy of the store: a restore of a backup is one (see [Back up and restore](backup-restore.md)). To look at a store that a server serves, connect to the server instead.

Loupe changes no byte of a store that was closed cleanly. It keeps its index of inbound references in the directory `loupe-index` of the store folder (see [The object browser](#the-object-browser)). A store that a writer left open gets a repair at the open, and the window says so: `<path>: the store was not closed cleanly: repaired the store` (see [Verify and repair](verify-repair.md#a-store-that-was-not-closed-cleanly)).

## Connect to a server

Press "Server", then fill in the dialog, as the `<zoeclient>` section takes these settings (see [TLS](clients.md#tls) in "Connect clients"):

- "Address": `HOST:PORT`, or the path of a unix domain socket;
- "Storage": the name of the storage, `1` by default;
- "TLS": for a server with TLS. Then give the paths of the PEM files: the client certificate, its key when the certificate file does not hold it, and the CA certificates that the server certificate must chain to, a file or a directory. Without CA certificates, Loupe uses those of the system. "Check the server name" checks that the server certificate names the server: the "Server name", or the host of the address.

Press "Connect". Loupe registers read-write first, and read-only when the server refuses: for a certificate of `--tls-read-only-client-ca`, or for a read-only store (see [TLS](server.md#tls) in "Run a server"). The badge beside the address says which: `read-only` or `read-write`. Loupe only reads in both cases: it sends no transaction.

Loupe keeps the address, the storage and the paths of the files of the last connect that succeeded, and the dialog starts with them. It keeps no key and no password. A key with a password does not work yet.

When the server goes away, the window shows an error line with the button "Reconnect". The field "As of" and the object of the pane stay, and the reconnect reads them again. "Disconnect" closes the connection.

## The object browser

- The tree starts at the root object. Below each object are the objects that it refers to.
- The pane shows the class, the oid, the serial, the size, the decoded state and the references of one object. The pane shows the start of a large state, and a button shows all of it.
- The inbound references of the object are the objects whose record refers to it. They come from an index that Loupe builds in the background the first time that it opens a folder, and keeps in the directory `loupe-index` of the folder. A later open reads the index and reads again only the objects that changed since, unless a pack ran: then Loupe builds the index again. While the index builds, the pane shows its progress and no list. The list is of the last transaction, whatever the field "As of" holds. A folder that Loupe cannot write shows no inbound references. You can remove `loupe-index` when Loupe does not have the folder open: the next open builds it again.
- The field "Path" of the pane takes a path from the Zope application, such as `/Plone/news`. Press Enter to open that object.
- The buttons "Objects" and "Space" switch between the object browser and the space screen.

## Time travel

- The field "As of" takes a tid, such as `0x03f0b0c0d0e0f000`. The tree and the pane then show each object as it was after the last transaction at or before that tid. An empty field shows the last transaction.
- The history of an object lists its revisions, newest first: the tid, the user, the description and the size of each. The button of a row sets the field "As of" to its tid.
- The diff compares the decoded states of two revisions, which you pick in the columns "From" and "To" of the history. Each change shows where it is in the state, and the value before and after it.

The user and the description of a transaction show at most 4 KiB of the record. A longer text ends with `…`.

## The space screen

The space screen measures the store as of its last transaction, at the start of the walk on a server:

- the size of each path, as a treemap, from the Zope application down. A click on an item opens its path;
- the size of each class: the current records, their bytes and their share, and the blob files;
- the 10 largest objects;
- the growth of the store over time;
- what a pack would remove, by class, at a tid or at the last transaction. This part needs the store folder: on a server, the screen does not show it.

Each measure reads the whole store, so it takes time on a large store. On a server, the walk reads every current record over the connection, and downloads every blob to count its size. The screen shows the progress. The button "Stop the walks" stops them, and "Walk again" starts them again.

## Not built yet

Loupe does not follow a live store, and does not edit. On a server, it shows no inbound references and does not run the dry run of a pack. A classic ZEO server is not tested yet.
