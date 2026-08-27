"""
staffalert — Modmail plugin

Pings a configured staff role when a thread has gone X day(s) without a staff
reply while a user is waiting. Follows the Modmail plugin conventions:
Cog-based, uses on_thread_reply / on_thread_ready events, persists config and
per-thread state via bot.api.get_plugin_partition(self), and runs a periodic
scanner.

Only real replies (?reply, ?anonreply, ?preply, snippets — anything routed
through Thread.reply) clear a thread's clock. Notes and plain staff chatter in
the channel are recorded by Modmail as "note"/"internal" log entries and never
reach on_thread_reply, so they deliberately do not count as answering the user.

Install:
    ?plugin add <githubuser>/<repo>/staffalert
    (or ?plugin load @local/staffalert while developing)

Quick start:
    ?staffalert role @Staff
    ?staffalert days 2
    ?staffalert channel #staff-alerts   (optional; defaults to the thread channel)
    ?staffalert enable
"""

import asyncio
from datetime import datetime, timedelta, timezone

import discord
from discord.ext import commands, tasks

from core import checks
from core.models import PermissionLevel, getLogger

logger = getLogger(__name__)

# Single Mongo document holding this plugin's guild-wide config.
CONFIG_ID = "staffalert-config"

# Per-thread waiting clocks live in the same partition, keyed by channel id and
# tagged with type="thread" so they never collide with the config document.
THREAD_DOC_TYPE = "thread"

DEFAULTS = {
    "_id": CONFIG_ID,
    "enabled": False,
    "role_id": None,        # role to ping (falls back to Modmail's mod roles if unset)
    "days": 1.0,            # threshold in days (float, so 0.5 = 12h works too)
    "alert_channel_id": None,  # where to ping; None = ping inside the thread channel
    "repeat": False,        # re-ping every interval while still stale, or just once
    "repeat_days": 1.0,     # interval between repeat pings, if repeat is on
}

# How often the background loop scans open threads.
SCAN_INTERVAL_MINUTES = 10

# Log entry types that are staff-side bookkeeping rather than a reply to the user.
# Modmail records ?note as "note" and plain staff chatter in a thread channel as
# "internal"; neither reaches on_thread_reply, so neither counts as answering.
IGNORED_LOG_TYPES = {"note", "internal"}


def _parse_log_timestamp(value):
    """Parse a Modmail log timestamp into an aware UTC datetime, or None."""
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str):
        try:
            dt = datetime.fromisoformat(value)
        except ValueError:
            return None
    else:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def waiting_since_from_log(log):
    """Work out when a thread started waiting on staff, from its Modmail log doc.

    Returns an aware UTC datetime, or None if staff answered last (or the log
    carries no usable timestamp). Notes and internal messages are skipped, so
    staff talking amongst themselves in the channel never clears the clock.

    The clock starts at the *first* user message following the last staff reply,
    not the most recent one — a user chasing their own thread must not make it
    look freshly asked. That mirrors on_thread_reply, which only starts a clock
    when one is not already running.
    """
    since = None
    for entry in reversed(log.get("messages") or []):
        if entry.get("type") in IGNORED_LOG_TYPES:
            continue
        if (entry.get("author") or {}).get("mod"):
            # Staff answered here, so the wait (if any) began after this point.
            return since
        since = _parse_log_timestamp(entry.get("timestamp")) or since
    if since is not None:
        return since
    return _parse_log_timestamp(log.get("created_at"))


class StaffAlert(commands.Cog):
    """Notify staff when a thread has no staff reply for X day(s)."""

    def __init__(self, bot):
        self.bot = bot
        # Config document (loaded on cog init).
        self.db = bot.api.get_plugin_partition(self)
        self.config = dict(DEFAULTS)
        # Per-thread waiting state: {channel_id: {"since": dt, "last_alert": dt|None}}
        self.state = {}
        self._ready = asyncio.Event()
        self.bot.loop.create_task(self._startup())
        self.scan_loop.start()

    def cog_unload(self):
        self.scan_loop.cancel()

    # ---------------------------------------------------------------- config

    async def _startup(self):
        await self.bot.wait_until_ready()
        await self._load_config()
        try:
            await self._rebuild_state()
        except Exception:
            # A failed rebuild must not leave the cog permanently unready; the
            # next user message will start a clock even if seeding fell over.
            logger.exception("staffalert: could not rebuild thread state; starting empty.")
        self._ready.set()

    async def _load_config(self):
        doc = await self.db.find_one({"_id": CONFIG_ID})
        if doc:
            merged = dict(DEFAULTS)
            merged.update(doc)
            self.config = merged
        else:
            await self.db.insert_one(dict(DEFAULTS))
            self.config = dict(DEFAULTS)

    async def _save_config(self):
        await self.db.update_one(
            {"_id": CONFIG_ID},
            {"$set": {k: v for k, v in self.config.items() if k != "_id"}},
            upsert=True,
        )

    def _threshold(self):
        return timedelta(days=float(self.config["days"]))

    def _repeat_delta(self):
        return timedelta(days=float(self.config["repeat_days"]))

    # ---------------------------------------------------------------- events

    @commands.Cog.listener()
    async def on_thread_ready(self, thread, creator, category, initial_message):
        # A user just opened a thread -> they are waiting for staff.
        await self._ready.wait()
        if not self.config["enabled"]:
            return
        await self._mark_waiting(thread.channel.id)

    @commands.Cog.listener()
    async def on_thread_reply(self, thread, from_mod, message, anonymous, plain):
        await self._ready.wait()
        cid = thread.channel.id
        if from_mod:
            # Staff answered -> clear the waiting clock. Done even while disabled,
            # so no stale document outlives a later enable.
            await self._forget(cid)
        elif self.config["enabled"] and cid not in self.state:
            # User replied with no clock running -> start one. An existing clock is
            # left alone so a chaser message cannot make the thread look fresh.
            await self._mark_waiting(cid)

    @commands.Cog.listener()
    async def on_thread_close(self, thread, closer, silent, delete_channel, message, scheduled):
        await self._ready.wait()
        await self._forget(thread.channel.id)

    # ------------------------------------------------------------- persistence

    @staticmethod
    def _thread_doc_id(channel_id):
        return f"{THREAD_DOC_TYPE}-{channel_id}"

    async def _mark_waiting(self, channel_id, since=None, last_alert=None):
        """Start a waiting clock, mirroring it to Mongo so it survives a restart."""
        if since is None:
            since = datetime.now(timezone.utc)
        self.state[channel_id] = {"since": since, "last_alert": last_alert}
        await self.db.update_one(
            {"_id": self._thread_doc_id(channel_id)},
            {
                "$set": {
                    "type": THREAD_DOC_TYPE,
                    "channel_id": channel_id,
                    "since": since,
                    "last_alert": last_alert,
                }
            },
            upsert=True,
        )

    async def _forget(self, channel_id):
        """Stop tracking a thread, in memory and on disk."""
        self.state.pop(channel_id, None)
        await self.db.delete_one({"_id": self._thread_doc_id(channel_id)})

    async def _record_alert(self, channel_id, when):
        """Remember that we just pinged, so repeat spacing survives a restart."""
        info = self.state.get(channel_id)
        if info is not None:
            info["last_alert"] = when
        await self.db.update_one(
            {"_id": self._thread_doc_id(channel_id)}, {"$set": {"last_alert": when}}
        )

    async def _rebuild_state(self):
        """Reload waiting clocks on startup and reconcile them against reality.

        Stored documents survive the restart, but the thread logs are the
        authority on whether anyone is still waiting — staff may have replied, or
        the thread may have closed, while the bot was down. So `since` is always
        recomputed from the log, and only `last_alert`, which nothing but this
        plugin knows, is carried across.
        """
        self.state = {}
        if not self.config["enabled"]:
            # Nothing is tracked while alerts are off; drop any leftovers.
            await self.db.delete_many({"type": THREAD_DOC_TYPE})
            return

        stored = {}
        async for doc in self.db.find({"type": THREAD_DOC_TYPE}):
            cid = doc.get("channel_id")
            since = _parse_log_timestamp(doc.get("since"))
            if cid is None or since is None:
                continue
            stored[cid] = {
                "since": since,
                "last_alert": _parse_log_timestamp(doc.get("last_alert")),
            }

        for thread_log in await self.bot.api.get_open_logs():
            try:
                cid = int(thread_log["channel_id"])
            except (KeyError, TypeError, ValueError):
                continue
            if self.bot.get_channel(cid) is None:
                continue  # Channel deleted out from under us.
            since = waiting_since_from_log(thread_log)
            if since is None:
                continue  # Staff answered last; nobody is waiting.

            previous = stored.get(cid)
            last_alert = None
            if previous is not None and since <= previous["since"]:
                # Same waiting episode as before the restart, so keep the alert
                # history and avoid re-pinging a one-shot alert on every boot.
                last_alert = previous["last_alert"]
            await self._mark_waiting(cid, since=since, last_alert=last_alert)

        # Discard documents for threads that closed or got answered while down.
        await self.db.delete_many(
            {"type": THREAD_DOC_TYPE, "channel_id": {"$nin": list(self.state)}}
        )
        logger.info("staffalert: tracking %d waiting thread(s) after rebuild.", len(self.state))

    # ---------------------------------------------------------------- scanner

    @tasks.loop(minutes=SCAN_INTERVAL_MINUTES)
    async def scan_loop(self):
        await self._ready.wait()
        if not self.config["enabled"]:
            return

        now = datetime.now(timezone.utc)
        threshold = self._threshold()

        for cid, info in list(self.state.items()):
            waited = now - info["since"]
            if waited < threshold:
                continue

            # Decide whether to (re)alert.
            last = info["last_alert"]
            if last is None:
                should_alert = True
            elif self.config["repeat"] and (now - last) >= self._repeat_delta():
                should_alert = True
            else:
                should_alert = False

            if not should_alert:
                continue

            channel = self.bot.get_channel(cid)
            if channel is None:
                # Thread channel gone; drop stale state.
                await self._forget(cid)
                continue

            await self._send_alert(channel, waited)
            await self._record_alert(cid, now)

    @scan_loop.before_loop
    async def _before_scan(self):
        await self.bot.wait_until_ready()
        await self._ready.wait()

    async def _send_alert(self, thread_channel, waited):
        mention = self._role_mention(thread_channel.guild)
        days_waited = waited.total_seconds() / 86400
        embed = discord.Embed(
            title="Unanswered Modmail thread",
            description=(
                f"This thread has been waiting **{days_waited:.1f} day(s)** "
                f"without a staff reply."
            ),
            color=discord.Color.orange(),
            timestamp=datetime.now(timezone.utc),
        )
        embed.add_field(name="Thread", value=thread_channel.mention, inline=False)

        target = thread_channel
        if self.config["alert_channel_id"]:
            alt = self.bot.get_channel(self.config["alert_channel_id"])
            if alt is not None:
                target = alt

        content = mention if mention else None
        allowed = discord.AllowedMentions(roles=True, everyone=False, users=False)
        try:
            await target.send(content=content, embed=embed, allowed_mentions=allowed)
        except discord.HTTPException:
            pass

    def _role_mention(self, guild):
        rid = self.config["role_id"]
        if rid:
            role = guild.get_role(rid)
            if role:
                return role.mention
        # Fall back to Modmail's configured mod roles / level mentions.
        mentions = self.bot.config["mention"]
        return mentions if mentions else ""

    # ---------------------------------------------------------------- commands

    @commands.group(name="staffalert", invoke_without_command=True)
    @checks.has_permissions(PermissionLevel.ADMINISTRATOR)
    async def staffalert(self, ctx):
        """Configure stale-thread staff alerts."""
        c = self.config
        role = ctx.guild.get_role(c["role_id"]) if c["role_id"] else None
        alert_chan = (
            self.bot.get_channel(c["alert_channel_id"])
            if c["alert_channel_id"]
            else None
        )
        embed = discord.Embed(
            title="Staff Alert — configuration",
            color=self.bot.main_color,
        )
        embed.add_field(name="Enabled", value=str(c["enabled"]), inline=True)
        embed.add_field(name="Threshold (days)", value=str(c["days"]), inline=True)
        embed.add_field(
            name="Role",
            value=role.mention if role else "(Modmail mod roles)",
            inline=True,
        )
        embed.add_field(
            name="Alert channel",
            value=alert_chan.mention if alert_chan else "(the thread itself)",
            inline=True,
        )
        embed.add_field(name="Repeat", value=str(c["repeat"]), inline=True)
        embed.add_field(
            name="Repeat interval (days)", value=str(c["repeat_days"]), inline=True
        )
        embed.add_field(
            name="Currently tracked threads",
            value=str(len(self.state)),
            inline=False,
        )
        await ctx.send(embed=embed)

    @staffalert.command(name="enable")
    @checks.has_permissions(PermissionLevel.ADMINISTRATOR)
    async def sa_enable(self, ctx):
        """Turn alerts on."""
        self.config["enabled"] = True
        await self._save_config()
        # Seed from the open threads straight away, so enabling does not leave the
        # bot blind until each waiting user happens to send another message.
        await self._rebuild_state()
        await ctx.send(
            f"Staff alerts **enabled**. Tracking **{len(self.state)}** waiting thread(s)."
        )

    @staffalert.command(name="disable")
    @checks.has_permissions(PermissionLevel.ADMINISTRATOR)
    async def sa_disable(self, ctx):
        """Turn alerts off."""
        self.config["enabled"] = False
        await self._save_config()
        # Clears tracked state, since nothing is tracked while alerts are off.
        await self._rebuild_state()
        await ctx.send("Staff alerts **disabled**.")

    @staffalert.command(name="days")
    @checks.has_permissions(PermissionLevel.ADMINISTRATOR)
    async def sa_days(self, ctx, days: float):
        """Set how many days of no staff reply before alerting. e.g. ?staffalert days 2"""
        if days <= 0:
            return await ctx.send("Days must be greater than 0.")
        self.config["days"] = days
        await self._save_config()
        await ctx.send(f"Threshold set to **{days} day(s)**.")

    @staffalert.command(name="role")
    @checks.has_permissions(PermissionLevel.ADMINISTRATOR)
    async def sa_role(self, ctx, role: discord.Role = None):
        """Set the role to ping. Omit the role to clear it (falls back to Modmail mod roles)."""
        self.config["role_id"] = role.id if role else None
        await self._save_config()
        if role:
            await ctx.send(f"Alerts will ping {role.mention}.")
        else:
            await ctx.send("Role cleared. Falling back to Modmail's mod roles.")

    @staffalert.command(name="channel")
    @checks.has_permissions(PermissionLevel.ADMINISTRATOR)
    async def sa_channel(self, ctx, channel: discord.TextChannel = None):
        """Set a separate channel for alerts. Omit to ping inside the thread channel."""
        self.config["alert_channel_id"] = channel.id if channel else None
        await self._save_config()
        if channel:
            await ctx.send(f"Alerts will be posted in {channel.mention}.")
        else:
            await ctx.send("Alerts will be posted inside the thread channel.")

    @staffalert.command(name="repeat")
    @checks.has_permissions(PermissionLevel.ADMINISTRATOR)
    async def sa_repeat(self, ctx, mode: bool, interval_days: float = None):
        """Enable/disable repeat pings. e.g. ?staffalert repeat true 1"""
        self.config["repeat"] = mode
        if interval_days is not None:
            if interval_days <= 0:
                return await ctx.send("Interval must be greater than 0.")
            self.config["repeat_days"] = interval_days
        await self._save_config()
        if mode:
            await ctx.send(
                f"Repeat pings **on**, every **{self.config['repeat_days']} day(s)**."
            )
        else:
            await ctx.send("Repeat pings **off** (one alert per stale thread).")


async def setup(bot):
    await bot.add_cog(StaffAlert(bot))
