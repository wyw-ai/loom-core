//! Fresh Lua state for each invocation. No host facilities by default.
use mlua::{HookTriggers, Lua, LuaOptions, StdLib, VmState};
use std::sync::atomic::{AtomicU32, Ordering};

pub fn vm() -> mlua::Result<Lua> {
    let lua = Lua::new_with(
        StdLib::TABLE | StdLib::STRING | StdLib::MATH | StdLib::UTF8,
        LuaOptions::default(),
    )?;
    // Base library loaders must also be removed; an authored tool receives no filesystem capability.
    for n in [
        "dofile",
        "loadfile",
        "load",
        "require",
        "print",
        "collectgarbage",
        "pcall",
        "xpcall",
    ] {
        lua.globals().raw_set(n, mlua::Value::Nil)?;
    }
    lua.set_memory_limit(16 * 1024 * 1024)?;
    let fuel = AtomicU32::new(0);
    lua.set_hook(
        HookTriggers::new().every_nth_instruction(1000),
        move |_, _| {
            if fuel.fetch_add(1, Ordering::Relaxed) >= 2000 {
                return Err(mlua::Error::runtime("Lua instruction budget exceeded"));
            }
            Ok(VmState::Continue)
        },
    )?;
    Ok(lua)
}

use mlua::{Function, LuaSerdeExt, Table};
pub const HANDLERS: &str = "loom.event.subscriptions";

fn register_lua_subscription(lua: &Lua, api: &Table) -> mlua::Result<()> {
    let handlers = lua.create_table()?;
    lua.set_named_registry_value(HANDLERS, handlers.clone())?;
    let subscribe =
        lua.create_function(move |_, (_, spec, callback): (Table, Table, Function)| {
            let id: String = spec.get("id")?;
            if id.trim().is_empty() || handlers.contains_key(&id[..])? {
                return Err(mlua::Error::runtime("empty or duplicate subscription id"));
            }
            let types: Vec<String> = spec.get("types")?;
            if types.is_empty() || types.iter().any(|ty| ty.is_empty()) {
                return Err(mlua::Error::runtime(
                    "subscription requires named event types",
                ));
            }
            let _: Option<String> = spec.get("source")?;
            spec.set("handler", callback)?;
            handlers.set(id, spec)
        })?;
    api.set("subscribe", subscribe)?;
    lua.globals().set("plugin", api.clone())
}

pub fn builder(hooks: &[(&str, &'static str)]) -> mlua::Result<(Lua, Table)> {
    let lua = vm()?;
    let api = lua.create_table()?;
    register_lua_subscription(&lua, &api)?;
    for &(name, registry) in hooks {
        let register = lua.create_function(move |vm, f: Function| {
            if !vm.named_registry_value::<mlua::Value>(registry)?.is_nil() {
                return Err(mlua::Error::runtime("duplicate hook"));
            }
            vm.set_named_registry_value(registry, f)
        })?;
        api.set(name, register)?;
    }

    Ok((lua, api))
}
pub fn initialize(lua: &Lua, api: Table, code: &str) -> mlua::Result<()> {
    lua.globals().set("loom", api.clone())?;
    let ret: mlua::Value = lua.load(code).set_mode(mlua::ChunkMode::Text).eval()?;
    if let mlua::Value::Function(init) = ret {
        init.call::<()>(api)?;
    }
    Ok(())
}

use crate::{
    db::{Connection, OptionalExtension, params},
    journal::Journal,
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::collections::BTreeSet;

pub struct Package<'a> {
    pub name: &'a str,
    pub version: &'a str,
    pub source: &'a str,
    pub api_version: u32,
    pub required: BTreeSet<String>,
}
pub struct Instance<'a> {
    pub id: &'a str,
    pub revision: &'a str,
    pub settings: Value,
    pub grants: BTreeSet<String>,
}
pub struct Runtime<'a> {
    pub journal: &'a Journal,
    pub hooks: &'a [(&'static str, &'static str)],
}
impl Runtime<'_> {
    pub fn activate(&self, c: &Connection, p: &Package, i: &Instance) -> Result<()> {
        ensure!(
            p.api_version == 1 && !p.version.is_empty() && !p.name.is_empty(),
            "incompatible plugin"
        );
        ensure!(
            !i.id.is_empty() && !i.revision.is_empty() && p.required.is_subset(&i.grants),
            "missing identity or grant"
        );
        let (vm, api) = builder(self.hooks)?;
        initialize(&vm, api, p.source)?;
        let config = json!({
            "package":p.name,"version":p.version,"code":p.source,
            "grants":i.grants,"settings":i.settings
        })
        .to_string();
        let definition = json!({
            "code":p.source,"required":p.required,"api_version":p.api_version
        })
        .to_string();
        let ns = self.journal.namespace();
        c.atomic(|| {
            let frozen = c.execute(
                "INSERT INTO core_packages VALUES(?,?,?,?) ON CONFLICT(ns,name,version)
                 DO UPDATE SET definition=excluded.definition
                 WHERE core_packages.definition=excluded.definition",
                params![ns, p.name, p.version, definition],
            )?;
            ensure!(frozen == 1, "package version conflict");
            let saved = c.execute(
                "INSERT INTO core_revisions(ns,id,revision,config) VALUES(?,?,?,?)
                 ON CONFLICT(ns,id,revision) DO UPDATE SET config=excluded.config
                 WHERE core_revisions.config=excluded.config",
                params![ns, i.id, i.revision, config],
            )?;
            ensure!(saved == 1, "revision conflict");
            c.execute(
                "INSERT INTO core_plugins(ns,id,revision,config,enabled) VALUES(?,?,?,?,1)
                 ON CONFLICT(ns,id) DO UPDATE SET enabled=1,
                 revision=excluded.revision,config=excluded.config",
                params![ns, i.id, i.revision, config],
            )?;
            Ok(())
        })
    }
    pub fn disable(&self, c: &Connection, id: &str) -> Result<()> {
        c.execute(
            "UPDATE core_plugins SET enabled=0 WHERE ns=? AND id=?",
            params![self.journal.namespace(), id],
        )?;
        Ok(())
    }
    fn load(
        &self,
        c: &Connection,
        id: &str,
        permission: &str,
        authorize: impl FnOnce(&str, &str) -> bool,
    ) -> Result<(Lua, Value)> {
        let raw = c
            .query_row(
                "SELECT config FROM core_plugins WHERE ns=? AND id=? AND enabled=1",
                params![self.journal.namespace(), id],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .context("plugin disabled")?;
        let config: Value = serde_json::from_str(&raw)?;
        ensure!(
            config["grants"]
                .as_array()
                .is_some_and(|g| g.contains(&json!(permission)))
                && authorize(id, permission),
            "permission denied"
        );
        let (vm, api) = builder(self.hooks)?;
        initialize(&vm, api, config["code"].as_str().context("missing code")?)?;
        Ok((vm, config["settings"].clone()))
    }
    pub fn hook(
        &self,
        c: &Connection,
        id: &str,
        permission: &str,
        data: Value,
        authorize: impl FnOnce(&str, &str) -> bool,
    ) -> Result<Value> {
        let (lua, settings) = self.load(c, id, permission, authorize)?;
        ensure!(
            self.hooks.iter().any(|(_, key)| *key == permission),
            "unknown hook"
        );
        let f: Function = lua.named_registry_value(permission)?;
        Ok(lua
            .from_value(f.call::<mlua::Value>((lua.to_value(&settings)?, lua.to_value(&data)?))?)?)
    }
    pub fn consume(
        &self,
        c: &Connection,
        id: &str,
        sub: &str,
        event_id: &str,
        authorize: impl FnOnce(&str, &str) -> bool,
        apply: impl FnOnce(&Connection, Value) -> Result<()>,
    ) -> Result<bool> {
        let (lua, settings) = self.load(c, id, "subscribe", authorize)?;
        let declarations: Table = lua.named_registry_value(HANDLERS)?;
        let spec: Table = declarations.get(sub)?;
        let event = self.journal.get(c, event_id)?;
        let types: Vec<String> = spec.get("types")?;
        let source: Option<String> = spec.get("source")?;
        if !types.iter().any(|t| event["type"] == *t)
            || source.is_some_and(|s| event["source"] != s)
        {
            return Ok(false);
        }
        self.journal
            .once(c, &json!([id, sub]).to_string(), event_id, |tx| {
                let f: Function = spec.get("handler")?;
                let result = lua.from_value(
                    f.call::<mlua::Value>((lua.to_value(&settings)?, lua.to_value(&event)?))?,
                )?;
                apply(tx, result)
            })
    }
}
