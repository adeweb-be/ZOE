//! The MCP handler of a session: the tools and the prompts of each
//! storage, and the resource `zoe://tail/NAME` of each storage when the
//! target has a feed.
//!
//! With one storage, the tools and the prompts take the arguments of
//! `Ops`. With several, each tool and each prompt also takes the
//! argument `storage`, which the handler takes out before `Ops` reads the
//! others. A missing or unknown storage name is a tool error for a tool,
//! and the JSON-RPC error -32602 for a prompt.
//!
//! The resource `zoe://tail/NAME` gives the newest lines of the feed of
//! the storage, oldest first, as `application/x-ndjson`. A read goes
//! through the gate of the storage, as a tool does. A subscription to it
//! starts a task that sends `notifications/resources/updated` after each
//! published commit, at most once in `NOTIFY_EVERY`. The task ends at the
//! unsubscribe and at the end of the session.
//!
//! The content tools run as the principal of the session, or as
//! Anonymous in the ops role, on the storages that have a catalog. A
//! session with a principal lists only the content tools: a call of an
//! ops tool gets the error of an unknown tool, and the session announces
//! no prompt and no resource. A session of the ops role lists the content
//! tools when a storage has a registered catalog at `initialize`. The list
//! of a session stays as it was at `initialize`.
//!
//! A session with a principal also lists the tools of the answer cache,
//! `answer_lookup` and `answer_store`, when the storages have a cache:
//! inside `zoe serve`, with a bound above 0. A call of one of them in
//! another session gets the error of an unknown tool.
//!
//! rmcp answers the other errors of the protocol, and the session goes on
//! after each: -32602 for an unknown tool, -32601 for a `tools/call`
//! without params, -32600 for a message of the wrong shape. A line that is
//! not JSON gets no reply.
//!
//! Over HTTP, the task of a subscription also sends `ping` to the client
//! once in each period of `Sessions::check`, and ends when the client does
//! not answer within that period. rmcp ends a session after its keep-alive
//! time without a message, but each notification is a message, and a
//! notification to a client that went away does not fail. So without the
//! check, a session with a subscription never ends while commits come.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use rmcp::handler::server::prompt::PromptContext;
use rmcp::handler::server::router::prompt::PromptRouter;
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::tool::ToolCallContext;
use rmcp::model::{
    CacheScope, CallToolRequestParams, CallToolResponse, CallToolResult, GetPromptRequestMethod,
    GetPromptRequestParams, GetPromptResponse, Implementation, InitializeRequestParams,
    InitializeResult, JsonObject, ListPromptsRequestMethod, ListPromptsResult,
    ListResourcesRequestMethod, ListResourcesResult, ListToolsResult, PaginatedRequestParams,
    PingRequest, Prompt, PromptArgument, ProtocolVersion, ReadResourceRequestMethod,
    ReadResourceRequestParams, ReadResourceResponse, ReadResourceResult, Resource,
    ResourceContents, ResourceUpdatedNotificationParam, ResultType, ServerCapabilities,
    ServerConfig, ServerRequest, SubscribeRequestMethod, SubscribeRequestParams, Tool,
    UnsubscribeRequestMethod, UnsubscribeRequestParams,
};
use rmcp::service::{Peer, PeerRequestOptions, RequestContext};
use rmcp::{ErrorData, RoleServer, ServerHandler, ServiceError};
use serde_json::{Value, json};
use tokio::sync::watch;
use tokio::task::AbortHandle;
use tokio::time::{Instant, Interval, MissedTickBehavior};
use zoe_core::Tid;

use crate::answers::{self, Answers, Ask};
use crate::content::{self, Call, Catalogs};
use crate::ops::{Ops, failure};
use crate::principal::Principal;
use crate::{Observer, Tail};

/// The instructions of the server.
const INSTRUCTIONS: &str = "The read-only ops tools and prompts of one ZOE store. Oids and tids \
                            are ZODB-form strings, for example 0x00. A path starts at \
                            root[\"Application\"], for example /plone/folder. No tool writes \
                            to the store.";

/// The instructions of a session with a principal.
const CONTENT: &str = "The read-only content tools of the catalog of one ZOE store. Each \
                       tool runs as the principal of the server: it gives only the rows that \
                       the principal may see. Tids are ZODB-form strings, for example 0x03. \
                       A path is a path of the catalog, for example /plone/folder. No tool \
                       writes to the store.";

/// The reason of `zoe_mcp_denied_total` of an ops tool, a prompt or the
/// tail in a session with a principal.
const DENIED_OPS: &str = "ops_tool";

/// The instructions that a server with several storages adds.
const SEVERAL: &str = " This server has several storages: each tool and each prompt takes the \
                       storage name in the argument storage.";

/// The scheme and the path of the tail of a storage, before its name.
const TAIL: &str = "zoe://tail/";

/// The content type of the tail.
const NDJSON: &str = "application/x-ndjson";

/// The shortest time between two notifications of one subscription.
const NOTIFY_EVERY: Duration = Duration::from_secs(1);

/// The content side of the sessions of a target: the catalog of each
/// storage, the principal of the sessions and the answer cache of each
/// storage.
#[derive(Default)]
pub(crate) struct Content {
    /// The catalog of each storage, in the order of the storages, `None`
    /// for a storage without one. A missing item is `None`.
    pub(crate) catalogs: Vec<Option<Arc<dyn Catalogs>>>,
    /// The principal of each session, or `None` for the ops role.
    pub(crate) principal: Option<Principal>,
    /// The answer cache of each storage, in the order of the storages,
    /// `None` for a storage without one. A missing item is `None`.
    pub(crate) answers: Vec<Option<Arc<Answers>>>,
}

/// What the sessions of a target share: the tools of each storage, the
/// routers, the lists that the sessions give, the feed and the observer.
pub(crate) struct Shared {
    /// The name and the tools of each storage, in their order.
    storages: Vec<(String, Ops)>,
    /// The catalogs of the storages and the principal.
    content: Content,
    /// The feed of the storages, or `None` when the target has none.
    tail: Option<Arc<dyn Tail>>,
    /// The observer of the sessions and the calls, or `None`.
    observer: Option<Arc<dyn Observer>>,
    /// The count and the bound of the sessions, or `None` for a session
    /// over stdio.
    sessions: Option<Sessions>,
    tools: ToolRouter<Ops>,
    prompts: PromptRouter<Ops>,
    /// The tools as `tools/list` gives them.
    listed_tools: Vec<Tool>,
    /// The prompts as `prompts/list` gives them.
    listed_prompts: Vec<Prompt>,
}

impl Shared {
    /// Return what the sessions of `storages` share. A storage is a name
    /// and the tools of its store. `storages` holds one storage at least.
    pub(crate) fn new(
        storages: Vec<(String, Ops)>,
        content: Content,
        tail: Option<Arc<dyn Tail>>,
        observer: Option<Arc<dyn Observer>>,
        sessions: Option<Sessions>,
    ) -> Arc<Self> {
        let tools = Ops::tool_router();
        let prompts = Ops::prompt_router();
        let mut listed_tools = tools.list_all();
        let mut listed_prompts = prompts.list_all();
        if storages.len() > 1 {
            let names = names(&storages);
            for tool in &mut listed_tools {
                tool.input_schema = Arc::new(with_storage(&tool.input_schema, &names));
            }
            for prompt in &mut listed_prompts {
                let argument = PromptArgument::new("storage")
                    .with_description(format!("The name of the storage: {names}."))
                    .with_required(true);
                prompt.arguments.get_or_insert_with(Vec::new).push(argument);
            }
        }
        Arc::new(Self {
            storages,
            content,
            tail,
            observer,
            sessions,
            tools,
            prompts,
            listed_tools,
            listed_prompts,
        })
    }

    /// Return the name and the tools of the storage that `arguments` name.
    /// With several storages, take the argument `storage` out of
    /// `arguments`. Return the message of the error when it is missing or
    /// names no storage.
    fn storage(&self, arguments: Option<&mut JsonObject>) -> Result<&(String, Ops), String> {
        if let [storage] = self.storages.as_slice() {
            return Ok(storage);
        }
        let names = names(&self.storages);
        let name = match arguments.and_then(|arguments| arguments.remove("storage")) {
            Some(Value::String(name)) => name,
            Some(other) => {
                return Err(format!(
                    "storage must be the name of a storage, one of {names}, not {other}"
                ));
            }
            None => {
                return Err(format!(
                    "this server has several storages: give the argument storage, one of {names}"
                ));
            }
        };
        self.storages
            .iter()
            .find(|(known, _)| *known == name)
            .ok_or_else(|| format!("unknown storage: {name}; the storages are {names}"))
    }

    /// Return the name of the storage that `arguments` name, without a
    /// change of `arguments`: the first storage when they name none.
    fn storage_name(&self, arguments: Option<&JsonObject>) -> &str {
        let named = arguments
            .and_then(|arguments| arguments.get("storage"))
            .and_then(Value::as_str);
        self.storages
            .iter()
            .find(|(known, _)| Some(known.as_str()) == named)
            .unwrap_or(&self.storages[0])
            .0
            .as_str()
    }

    /// Return the name of the storage of the tail `uri`: the first storage
    /// when `uri` names none.
    fn tail_name(&self, uri: &str) -> &str {
        self.tail_of(uri).unwrap_or(&self.storages[0]).0.as_str()
    }

    /// Return the catalog of the storage `name`, or `None`.
    fn catalogs(&self, name: &str) -> Option<Arc<dyn Catalogs>> {
        let i = self.storages.iter().position(|(known, _)| known == name)?;
        self.content.catalogs.get(i).cloned().flatten()
    }

    /// Tell if a storage has a catalog.
    fn has_catalogs(&self) -> bool {
        self.content.catalogs.iter().any(Option::is_some)
    }

    /// Return the answer cache of the storage `name`, or `None`.
    fn answers(&self, name: &str) -> Option<Arc<Answers>> {
        let i = self.storages.iter().position(|(known, _)| known == name)?;
        self.content.answers.get(i).cloned().flatten()
    }

    /// Tell if a storage has an answer cache.
    fn has_answers(&self) -> bool {
        self.content.answers.iter().any(Option::is_some)
    }

    /// Count a refusal of the reason `reason` on the storage `storage`.
    fn denied(&self, storage: &str, reason: &str) {
        if let Some(observer) = &self.observer {
            observer.denied(storage, reason);
        }
    }

    /// Return the content tools as a session lists them, and the tools of
    /// the answer cache when a storage has one. `site` is `None` when no
    /// storage has several catalogs, else `Some(required)`.
    fn content_tools(&self, site: Option<bool>) -> Vec<Tool> {
        let mut tools = content::tools(site);
        if self.has_answers() {
            tools.extend(answers::tools(site));
        }
        if self.storages.len() > 1 {
            let names = names(&self.storages);
            for tool in &mut tools {
                tool.input_schema = Arc::new(with_storage(&tool.input_schema, &names));
            }
        }
        tools
    }

    /// Return the tools that a session can list, for `get_tool` before the
    /// list of the session is known.
    fn any_tools(&self) -> Vec<Tool> {
        let mut tools = match self.content.principal {
            Some(_) => Vec::new(),
            None => self.listed_tools.clone(),
        };
        if self.has_catalogs() {
            tools.extend(self.content_tools(Some(false)));
        }
        tools
    }

    /// Return the tools of a session that starts now. The call reads the
    /// registered catalogs of each storage, on the blocking pool.
    async fn session_tools(self: &Arc<Self>) -> Vec<Tool> {
        let catalogs: Vec<Arc<dyn Catalogs>> =
            self.content.catalogs.iter().flatten().cloned().collect();
        // The most catalogs of a storage: 0, 1 or 2 and more.
        let most = tokio::task::spawn_blocking(move || {
            catalogs
                .iter()
                .map(|catalogs| content::registered(&**catalogs, 2).map_or(0, |found| found.len()))
                .max()
                .unwrap_or(0)
        })
        .await
        .unwrap_or(0);
        let site = (most > 1).then_some(self.storages.len() == 1);
        match self.content.principal {
            Some(_) if self.has_catalogs() => self.content_tools(site),
            Some(_) => Vec::new(),
            None => {
                let mut tools = self.listed_tools.clone();
                if most > 0 {
                    tools.extend(self.content_tools(site));
                }
                tools
            }
        }
    }

    /// Return the name and the tools of the storage of the tail `uri`, or
    /// `None` when `uri` is no tail of a storage of the target.
    fn tail_of(&self, uri: &str) -> Option<&(String, Ops)> {
        let name = uri.strip_prefix(TAIL)?;
        self.storages.iter().find(|(known, _)| known == name)
    }
}

/// Return the names of `storages`, separated by commas.
fn names(storages: &[(String, Ops)]) -> String {
    let names: Vec<&str> = storages.iter().map(|(name, _)| name.as_str()).collect();
    names.join(", ")
}

/// Return `schema` with the string property `storage`, which it requires.
fn with_storage(schema: &JsonObject, names: &str) -> JsonObject {
    let mut schema = schema.clone();
    let property = json!({
        "type": "string",
        "description": format!("The name of the storage: {names}."),
    });
    match schema.get_mut("properties") {
        Some(Value::Object(properties)) => {
            properties.insert("storage".to_owned(), property);
        }
        _ => {
            schema.insert("properties".to_owned(), json!({ "storage": property }));
        }
    }
    match schema.get_mut("required") {
        Some(Value::Array(required)) => required.push(json!("storage")),
        _ => {
            schema.insert("required".to_owned(), json!(["storage"]));
        }
    }
    schema
}

/// The count of the sessions over HTTP, their bound, and the check of
/// the client of a subscription.
pub(crate) struct Sessions {
    /// The sessions that run.
    open: AtomicUsize,
    /// The most sessions that run at once.
    bound: usize,
    /// The time between two pings of the client of a subscription, and the
    /// longest time that the client takes to answer one.
    check: Duration,
}

impl Sessions {
    /// Return the count of the sessions, with at most `bound` at once. A
    /// subscription pings its client once in `check`.
    pub(crate) fn new(bound: usize, check: Duration) -> Self {
        Self {
            open: AtomicUsize::new(0),
            bound,
            check,
        }
    }
}

/// The place of a session in the count of the sessions. Its drop gives the
/// place back.
struct Place {
    shared: Arc<Shared>,
}

impl Place {
    /// Take a place in the count of `shared`. Return `None` when the count
    /// is at its bound.
    fn take(shared: &Arc<Shared>, sessions: &Sessions) -> Option<Self> {
        sessions
            .open
            .try_update(Ordering::AcqRel, Ordering::Acquire, |open| {
                (open < sessions.bound).then_some(open + 1)
            })
            .ok()?;
        if let Some(observer) = &shared.observer {
            observer.session_opened();
        }
        Some(Self {
            shared: Arc::clone(shared),
        })
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        if let Some(sessions) = &self.shared.sessions {
            sessions.open.fetch_sub(1, Ordering::AcqRel);
        }
        if let Some(observer) = &self.shared.observer {
            observer.session_closed();
        }
    }
}

/// The handler of one session.
pub(crate) struct Service {
    shared: Arc<Shared>,
    /// The place of the session in the count, from its `initialize` on.
    place: OnceLock<Place>,
    /// The tools that the session lists, from its `initialize` or its
    /// first list on.
    tools: tokio::sync::OnceCell<Vec<Tool>>,
    /// The task of each subscription, by the uri of its resource.
    subscriptions: Mutex<HashMap<String, AbortHandle>>,
}

impl Service {
    /// Return the handler of a new session of `shared`.
    pub(crate) fn new(shared: Arc<Shared>) -> Self {
        Self {
            shared,
            place: OnceLock::new(),
            tools: tokio::sync::OnceCell::new(),
            subscriptions: Mutex::default(),
        }
    }

    /// Return the tools that the session lists.
    async fn tools(&self) -> &Vec<Tool> {
        self.tools.get_or_init(|| self.shared.session_tools()).await
    }

    /// Tell if the session runs as a principal.
    fn principal(&self) -> bool {
        self.shared.content.principal.is_some()
    }

    /// Run the content tool of `request` on the storage that it names.
    async fn content(
        &self,
        mut request: CallToolRequestParams,
    ) -> Result<CallToolResponse, ErrorData> {
        let shared = &self.shared;
        let (name, ops) = match shared.storage(request.arguments.as_mut()) {
            Ok(storage) => storage,
            Err(message) => return Ok(failure(&message).into()),
        };
        let Some(catalogs) = shared.catalogs(name) else {
            return Err(ErrorData::invalid_params("tool not found", None));
        };
        let cache = if answers::is_answer_tool(&request.name) {
            let Some(cache) = shared.answers(name) else {
                return Err(ErrorData::invalid_params("tool not found", None));
            };
            Some(cache)
        } else {
            None
        };
        if let Some(observer) = &shared.observer {
            observer.tool_called(name, &request.name);
        }
        let principal = shared
            .content
            .principal
            .clone()
            .unwrap_or_else(Principal::anonymous);
        let target = Arc::clone(&ops.target);
        let tool = request.name.to_string();
        let arguments = request.arguments.unwrap_or_default();
        let answer = ops
            .gate
            .run(move || {
                let call = Call {
                    catalogs: &*catalogs,
                    target: &target,
                    principal: &principal,
                    tool: &tool,
                };
                match &cache {
                    Some(cache) => Ask {
                        call,
                        cache: cache.as_ref(),
                    }
                    .run(&arguments),
                    None => call.run(&arguments),
                }
            })
            .await;
        let answer = match answer {
            Ok(answer) => answer,
            Err(refused) => return Ok(failure(&format!("the call stopped: {refused}")).into()),
        };
        if let Some(reason) = answer.denied {
            shared.denied(name, reason);
        }
        Ok(match answer.result {
            Ok(value) => CallToolResult::structured(value),
            Err(text) => failure(&text),
        }
        .into())
    }

    /// Return the tasks of the subscriptions.
    fn subscriptions(&self) -> std::sync::MutexGuard<'_, HashMap<String, AbortHandle>> {
        self.subscriptions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for Service {
    /// End the task of each subscription with the session.
    fn drop(&mut self) {
        for (_, task) in self.subscriptions().drain() {
            task.abort();
        }
    }
}

/// Return true when the client of `context` reads the cache hints of a
/// list, as the macros of rmcp give them.
fn cache_hints(context: &RequestContext<RoleServer>) -> bool {
    context
        .protocol_version()
        .is_some_and(|version| version >= ProtocolVersion::V_2026_07_28)
}

impl ServerHandler for Service {
    fn get_info(&self) -> ServerConfig {
        if self.principal() {
            let mut instructions = CONTENT.to_owned();
            if self.shared.storages.len() > 1 {
                instructions.push_str(SEVERAL);
            }
            return ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
                .with_server_info(Implementation::new("zoe", env!("CARGO_PKG_VERSION")))
                .with_instructions(instructions);
        }
        let builder = ServerCapabilities::builder()
            .enable_tools()
            .enable_prompts();
        let capabilities = if self.shared.tail.is_some() {
            builder
                .enable_resources()
                .enable_resources_subscribe()
                .build()
        } else {
            builder.build()
        };
        let mut instructions = INSTRUCTIONS.to_owned();
        if self.shared.storages.len() > 1 {
            instructions.push_str(SEVERAL);
        }
        ServerConfig::new(capabilities)
            .with_server_info(Implementation::new("zoe", env!("CARGO_PKG_VERSION")))
            .with_instructions(instructions)
    }

    /// Count the session, then answer as rmcp does. A session past the
    /// bound fails its `initialize`.
    async fn initialize(
        &self,
        request: InitializeRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<InitializeResult, ErrorData> {
        if let Some(sessions) = &self.shared.sessions
            && self.place.get().is_none()
        {
            let place = Place::take(&self.shared, sessions).ok_or_else(|| {
                ErrorData::internal_error(
                    format!(
                        "the server runs {} MCP sessions, its bound: try again later",
                        sessions.bound
                    ),
                    None,
                )
            })?;
            let _ = self.place.set(place);
        }
        context.peer.set_peer_info(request.clone());
        // The list of the tools is that of the start of the session.
        self.tools().await;
        self.negotiate_initialize(&request)
    }

    async fn call_tool(
        &self,
        mut request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let shared = &self.shared;
        if content::is_content_tool(&request.name)
            || (answers::is_answer_tool(&request.name) && shared.has_answers())
        {
            return self.content(request).await;
        }
        if self.principal() {
            if shared.tools.has_route(&request.name) {
                shared.denied(shared.storage_name(request.arguments.as_ref()), DENIED_OPS);
            }
            return Err(ErrorData::invalid_params("tool not found", None));
        }
        // An unknown tool gets the error of rmcp, whatever its arguments.
        if !shared.tools.has_route(&request.name) {
            let (_, ops) = &shared.storages[0];
            return shared
                .tools
                .call(ToolCallContext::new(ops, request, context))
                .await;
        }
        let (name, ops) = match shared.storage(request.arguments.as_mut()) {
            Ok(storage) => storage,
            Err(message) => return Ok(failure(&message).into()),
        };
        if let Some(observer) = &shared.observer {
            observer.tool_called(name, &request.name);
        }
        shared
            .tools
            .call(ToolCallContext::new(ops, request, context))
            .await
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let hints = cache_hints(&context);
        Ok(ListToolsResult {
            result_type: Some(ResultType::COMPLETE),
            tools: self.tools().await.clone(),
            meta: None,
            next_cursor: None,
            ttl_ms: hints.then_some(0),
            cache_scope: hints.then_some(CacheScope::Public),
        })
    }

    fn get_tool(&self, name: &str) -> Option<Tool> {
        match self.tools.get() {
            Some(tools) => tools.iter().find(|tool| tool.name == name).cloned(),
            None => self
                .shared
                .any_tools()
                .into_iter()
                .find(|tool| tool.name == name),
        }
    }

    async fn get_prompt(
        &self,
        mut request: GetPromptRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<GetPromptResponse, ErrorData> {
        let shared = &self.shared;
        if self.principal() {
            shared.denied(shared.storage_name(request.arguments.as_ref()), DENIED_OPS);
            return Err(ErrorData::method_not_found::<GetPromptRequestMethod>());
        }
        let ops = if shared.prompts.has_route(&request.name) {
            let (_, ops) = shared
                .storage(request.arguments.as_mut())
                .map_err(|message| ErrorData::invalid_params(message, None))?;
            ops
        } else {
            // An unknown prompt gets the error of rmcp.
            &shared.storages[0].1
        };
        let prompt = PromptContext::new(ops, request.name, request.arguments, context);
        shared.prompts.get_prompt(prompt).await
    }

    async fn list_prompts(
        &self,
        _request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListPromptsResult, ErrorData> {
        if self.principal() {
            return Err(ErrorData::method_not_found::<ListPromptsRequestMethod>());
        }
        let hints = cache_hints(&context);
        Ok(ListPromptsResult {
            result_type: Some(ResultType::COMPLETE),
            prompts: self.shared.listed_prompts.clone(),
            meta: None,
            next_cursor: None,
            ttl_ms: hints.then_some(0),
            cache_scope: hints.then_some(CacheScope::Public),
        })
    }

    async fn list_resources(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, ErrorData> {
        if self.shared.tail.is_none() || self.principal() {
            return Err(ErrorData::method_not_found::<ListResourcesRequestMethod>());
        }
        let resources = self
            .shared
            .storages
            .iter()
            .map(|(name, _)| {
                Resource::new(format!("{TAIL}{name}"), format!("tail-{name}"))
                    .with_title(format!("The tail of the storage {name}"))
                    .with_description(format!(
                        "The newest {} commits of the feed of the storage {name}, oldest \
                         first, one JSON object per line. Subscribe to get a notification \
                         after each commit, at most one per second.",
                        crate::TAIL_LINES
                    ))
                    .with_mime_type(NDJSON)
            })
            .collect();
        Ok(ListResourcesResult::with_all_items(resources))
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        if self.principal() {
            self.shared
                .denied(self.shared.tail_name(&request.uri), DENIED_OPS);
            return Err(ErrorData::method_not_found::<ReadResourceRequestMethod>());
        }
        let Some(tail) = self.shared.tail.clone() else {
            return Err(ErrorData::method_not_found::<ReadResourceRequestMethod>());
        };
        let Some((name, ops)) = self.shared.tail_of(&request.uri) else {
            return Err(ErrorData::resource_not_found(
                format!("no resource {}", request.uri),
                None,
            ));
        };
        let name = name.clone();
        // The read is synchronous: it reads the store or waits for the
        // feed.
        let text = match ops.gate.run(move || tail.read(&name)).await {
            Ok(Ok(text)) => text,
            Ok(Err(message)) => return Err(ErrorData::internal_error(message, None)),
            Err(refused) => {
                return Err(ErrorData::internal_error(
                    format!("the read stopped: {refused}"),
                    None,
                ));
            }
        };
        let contents = ResourceContents::text(text, request.uri).with_mime_type(NDJSON);
        Ok(ReadResourceResult::new(vec![contents]).into())
    }

    #[allow(deprecated)]
    async fn subscribe(
        &self,
        request: SubscribeRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<(), ErrorData> {
        if self.principal() {
            self.shared
                .denied(self.shared.tail_name(&request.uri), DENIED_OPS);
            return Err(ErrorData::method_not_found::<SubscribeRequestMethod>());
        }
        let Some(tail) = &self.shared.tail else {
            return Err(ErrorData::method_not_found::<SubscribeRequestMethod>());
        };
        let Some((name, _)) = self.shared.tail_of(&request.uri) else {
            return Err(ErrorData::resource_not_found(
                format!("no resource {}", request.uri),
                None,
            ));
        };
        let mut subscriptions = self.subscriptions();
        if subscriptions.contains_key(&request.uri) {
            return Ok(());
        }
        let Some(mut changes) = tail.watch(name) else {
            return Err(ErrorData::internal_error(
                format!("the feed of the storage {name} does not run"),
                None,
            ));
        };
        // Only the commits after the subscribe count.
        changes.borrow_and_update();
        let check = self.shared.sessions.as_ref().map(|sessions| sessions.check);
        let task = tokio::spawn(follow(changes, context.peer, request.uri.clone(), check));
        subscriptions.insert(request.uri, task.abort_handle());
        Ok(())
    }

    #[allow(deprecated)]
    async fn unsubscribe(
        &self,
        request: UnsubscribeRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<(), ErrorData> {
        if self.shared.tail.is_none() || self.principal() {
            return Err(ErrorData::method_not_found::<UnsubscribeRequestMethod>());
        }
        if let Some(task) = self.subscriptions().remove(&request.uri) {
            task.abort();
        }
        Ok(())
    }
}

/// Send `notifications/resources/updated` of `uri` to `peer` after each
/// change of `changes`, at most once in `NOTIFY_EVERY`. A change during the
/// pause gives one notification after it. With `check`, ping the client
/// once in `check`, and end when it does not answer within `check`.
async fn follow(
    mut changes: watch::Receiver<Tid>,
    peer: Peer<RoleServer>,
    uri: String,
    check: Option<Duration>,
) {
    let mut pings = check.map(|every| {
        let mut pings = tokio::time::interval_at(Instant::now() + every, every);
        pings.set_missed_tick_behavior(MissedTickBehavior::Delay);
        (pings, every)
    });
    loop {
        // The ping comes first: the changes are ready after each pause
        // while commits come, and they must not hold the ping back.
        tokio::select! {
            biased;
            every = next_ping(&mut pings) => {
                if !answers(&peer, every).await {
                    return;
                }
            }
            changed = changes.changed() => {
                if changed.is_err() {
                    return;
                }
                let updated = ResourceUpdatedNotificationParam::new(uri.clone());
                if peer.notify_resource_updated(updated).await.is_err() {
                    return;
                }
                tokio::time::sleep(NOTIFY_EVERY).await;
            }
        }
    }
}

/// Wait for the next ping of `pings`. Return the longest time that the
/// client takes to answer it. Without pings, wait for ever.
async fn next_ping(pings: &mut Option<(Interval, Duration)>) -> Duration {
    match pings {
        Some((pings, every)) => {
            pings.tick().await;
            *every
        }
        None => std::future::pending().await,
    }
}

/// Ping the client of `peer`. Return true when it answers within `wait`.
/// An error that the client answers is an answer.
async fn answers(peer: &Peer<RoleServer>, wait: Duration) -> bool {
    let ping = ServerRequest::PingRequest(PingRequest::default());
    let sent = peer
        .send_request_with_option(ping, PeerRequestOptions::with_timeout(wait))
        .await;
    let answer = match sent {
        Ok(request) => request.await_response().await,
        Err(error) => Err(error),
    };
    matches!(answer, Ok(_) | Err(ServiceError::McpError(_)))
}
