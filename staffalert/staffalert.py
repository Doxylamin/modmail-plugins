"""
staffalert — Modmail plugin

Pings a configured staff role when a thread has gone X day(s) without a staff
reply while a user is waiting. Follows the Modmail plugin conventions:
Cog-based, uses on_thread_reply / on_thread_ready events, persists per-thread
state via bot.api.get_plugin_partition(self), and runs a periodic scanner.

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
from core.models import PermissionLevel

# Single Mongo document holding this plugin's guild-wide config.
CONFIG_ID = "staffalert-config"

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
        self.bot.loop.create_task(self._load_config())
        self.scan_loop.start()

    def cog_unload(self):
        self.scan_loop.cancel()

    # ---------------------------------------------------------------- config

    async def _load_config(self):
        await self.bot.wait_until_ready()
        doc = await self.db.find_one({"_id": CONFIG_ID})
        if doc:
            merged = dict(DEFAULTS)
            merged.update(doc)
            self.config = merged
        else:
            await self.db.insert_one(dict(DEFAULTS))
            self.config = dict(DEFAULTS)
        self._ready.set()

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
        self._mark_waiting(thread.channel.id)

    @commands.Cog.listener()
    async def on_thread_reply(self, thread, from_mod, message, anonymous, plain):
        cid = thread.channel.id
        if from_mod:
            # Staff answered -> clear the waiting clock.
            self.state.pop(cid, None)
        else:
            # User (re)replied -> start/restart the waiting clock if not already set.
            if cid not in self.state:
                self._mark_waiting(cid)

    @commands.Cog.listener()
    async def on_thread_close(self, thread, closer, silent, delete_channel, message, scheduled):
        self.state.pop(thread.channel.id, None)

    def _mark_waiting(self, channel_id):
        self.state[channel_id] = {
            "since": datetime.now(timezone.utc),
            "last_alert": None,
        }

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
                self.state.pop(cid, None)
                continue

            await self._send_alert(channel, waited)
            info["last_alert"] = now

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
        await ctx.send("Staff alerts **enabled**.")

    @staffalert.command(name="disable")
    @checks.has_permissions(PermissionLevel.ADMINISTRATOR)
    async def sa_disable(self, ctx):
        """Turn alerts off."""
        self.config["enabled"] = False
        await self._save_config()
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
