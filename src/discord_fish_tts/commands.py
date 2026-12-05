"""Discord slash commands + DM handler."""
from __future__ import annotations

import asyncio
import logging
import re
import time

import discord
from discord import app_commands
from discord.ext import commands, tasks

_SLASH_TEXT_RE = re.compile(r'^\s*/[a-zA-Z]\w*')

from .config_store import ConfigStore
from .tts_pipeline import PipelineRegistry, TTSJob, get_user_voice, set_user_voice
from .validators import ValidationError, check_text
from .voice_manager import VoiceManager

log = logging.getLogger(__name__)


class TTSCog(commands.Cog):
    def __init__(
        self,
        bot: commands.Bot,
        voice_manager: VoiceManager,
        registry: PipelineRegistry,
        config_store: ConfigStore,
        owner_id_provider,
        max_text_len: int,
        idle_timeout_s: int = 300,
    ) -> None:
        self.bot = bot
        self.voice_manager = voice_manager
        self.registry = registry
        self.config = config_store
        self._owner_id_provider = owner_id_provider
        self.max_text_len = max_text_len
        self._idle_timeout_s = idle_timeout_s
        self._empty_since: dict[int, float] = {}
        if idle_timeout_s > 0:
            self._idle_check.start()

    def cog_unload(self) -> None:
        self._idle_check.cancel()

    @tasks.loop(seconds=60)
    async def _idle_check(self) -> None:
        try:
            now = time.time()
            for guild in list(self.bot.guilds):
                vc = guild.voice_client
                if vc is None:
                    self._empty_since.pop(guild.id, None)
                    continue
                channel = vc.channel
                humans = [m for m in channel.members if not m.bot]
                if humans:
                    self._empty_since.pop(guild.id, None)
                    continue
                first_empty = self._empty_since.get(guild.id)
                if first_empty is None:
                    self._empty_since[guild.id] = now
                    continue
                if now - first_empty >= self._idle_timeout_s:
                    log.info(
                        "guild %d (%s): voice channel #%s empty for %ds, leaving",
                        guild.id, guild.name, channel.name,
                        int(now - first_empty),
                    )
                    try:
                        await vc.disconnect(force=False)
                    except Exception:
                        log.exception("idle disconnect failed for guild %d", guild.id)
                    finally:
                        self._empty_since.pop(guild.id, None)
        except Exception:
            log.exception("idle check loop iteration failed")

    @_idle_check.before_loop
    async def _idle_check_before(self) -> None:
        await self.bot.wait_until_ready()

    # ---- helpers ----

    def _owner_id(self) -> int | None:
        return self._owner_id_provider()

    def _is_owner(self, user_id: int) -> bool:
        oid = self._owner_id()
        return oid is not None and user_id == oid

    def _is_allowed(self, user_id: int) -> bool:
        return self._is_owner(user_id) or self.config.is_user_whitelisted(user_id)

    def _effective_voice_id(self, user_id: int) -> str | None:
        return get_user_voice(user_id) or self.config.get_voice_id()

    def _user_voice_channel(self, member: discord.Member) -> discord.VoiceChannel | None:
        if member.voice and isinstance(member.voice.channel, discord.VoiceChannel):
            return member.voice.channel
        return None

    def _find_user_voice_anywhere(
        self, user_id: int
    ) -> tuple[int, int] | None:
        for guild in self.bot.guilds:
            member = guild.get_member(user_id)
            if member and member.voice and member.voice.channel:
                return guild.id, member.voice.channel.id
        return None

    async def _deny_if_not_allowed(self, interaction: discord.Interaction) -> bool:
        if not self._is_allowed(interaction.user.id):
            await interaction.response.send_message(
                "You are not authorized to use this bot.", ephemeral=True
            )
            return True
        return False

    async def _deny_if_not_owner(self, interaction: discord.Interaction) -> bool:
        if not self._is_owner(interaction.user.id):
            await interaction.response.send_message(
                "Only the bot owner can use this command.", ephemeral=True
            )
            return True
        return False

    # ---- /say ----

    @app_commands.command(name="say", description="Speak text in the bot's current voice channel.")
    @app_commands.describe(text="Text to speak (max 200 chars)")
    async def say(self, interaction: discord.Interaction, text: str) -> None:
        try:
            text = check_text(text, max_len=self.max_text_len)
        except ValidationError as e:
            await interaction.response.send_message(str(e), ephemeral=True)
            return

        if await self._deny_if_not_allowed(interaction):
            return

        if not isinstance(interaction.user, discord.Member):
            await interaction.response.send_message("Run /say from a server.", ephemeral=True)
            return

        active_voice = self._effective_voice_id(interaction.user.id)
        if active_voice is None:
            await interaction.response.send_message(
                "No voice configured. Run `/myvoice set <fish_voice_id>` first!",
                ephemeral=True,
            )
            return

        user_ch = self._user_voice_channel(interaction.user)
        if user_ch is None:
            await interaction.response.send_message(
                "Join a voice channel first.", ephemeral=True,
            )
            return

        bot_ch_id = self.voice_manager.current_channel_id(interaction.guild_id)  # type: ignore[arg-type]
        if bot_ch_id is None:
            await interaction.response.send_message(
                "I'm not in voice. Run `/join` to summon me.", ephemeral=True,
            )
            return
        if bot_ch_id != user_ch.id:
            bot_ch = interaction.guild.get_channel(bot_ch_id) if interaction.guild else None
            ch_name = bot_ch.name if bot_ch else str(bot_ch_id)
            guild_name = interaction.guild.name if interaction.guild else "this server"
            await interaction.response.send_message(
                f"I'm in **#{ch_name}** of **{guild_name}**. "
                f"Run `/join` from your channel to bring me over.",
                ephemeral=True,
            )
            return

        pipeline = self.registry.get_or_create(interaction.guild_id)  # type: ignore[arg-type]
        try:
            await pipeline.enqueue(TTSJob(
                text=text,
                user_id=interaction.user.id,
                guild_id=interaction.guild_id,  # type: ignore[arg-type]
                voice_channel_id=user_ch.id,
                voice_id=active_voice,
            ))
        except asyncio.QueueFull:
            await interaction.response.send_message(
                "Queue is full, try again in a moment.", ephemeral=True
            )
            return

        await interaction.response.send_message("Queued.", ephemeral=True)

    # ---- /join /leave /skip ----

    @app_commands.command(
        name="join",
        description="Summon the bot to a voice channel (defaults to yours).",
    )
    @app_commands.describe(
        channel="Voice channel to summon to. Leave empty to use your current channel.",
    )
    async def join(
        self,
        interaction: discord.Interaction,
        channel: discord.VoiceChannel | None = None,
    ) -> None:
        if await self._deny_if_not_allowed(interaction):
            return
        if interaction.guild_id is None:
            await interaction.response.send_message(
                "Run /join from a server, not in DM.", ephemeral=True,
            )
            return

        target = channel
        if target is None:
            if not isinstance(interaction.user, discord.Member):
                await interaction.response.send_message(
                    "Run /join from a server.", ephemeral=True,
                )
                return
            target = self._user_voice_channel(interaction.user)
            if target is None:
                await interaction.response.send_message(
                    "Join a voice channel first, or specify one: `/join channel:<name>`.",
                    ephemeral=True,
                )
                return
        elif target.guild.id != interaction.guild_id:
            await interaction.response.send_message(
                "That voice channel is not in this server.", ephemeral=True,
            )
            return

        current_ch_id = self.voice_manager.current_channel_id(interaction.guild_id)
        if (current_ch_id is not None and current_ch_id != target.id):
            guild = interaction.guild
            vc = guild.voice_client if guild else None
            if vc is not None and vc.is_playing():
                cur_ch = guild.get_channel(current_ch_id) if guild else None
                cur_name = cur_ch.name if cur_ch else str(current_ch_id)
                await interaction.response.send_message(
                    f"I'm currently playing TTS in **#{cur_name}**. "
                    f"Run `/skip` first if you want to move me.",
                    ephemeral=True,
                )
                return

        await self.voice_manager.ensure_in_channel(interaction.guild_id, target.id)
        await interaction.response.send_message(f"Joined {target.name}.", ephemeral=True)

    @app_commands.command(name="leave", description="Disconnect the bot from its voice channel.")
    async def leave(self, interaction: discord.Interaction) -> None:
        if await self._deny_if_not_allowed(interaction):
            return
Use code with caution.
ok = await self.voice_manager.leave(interaction.guild_id)  # type: ignore[arg-type]
msg = "Left the voice channel." if ok else "I'm not in a voice channel here."
await interaction.response.send_message(msg, ephemeral=True)
@app_commands.command(name="skip", description="Skip the currently playing TTS.")
async def skip(self, interaction: discord.Interaction) -> None:
if await self._deny_if_not_allowed(interaction):
return
pipeline = self.registry.get_or_create(interaction.guild_id)  # type: ignore[arg-type]
ok = await pipeline.skip_current()
msg = "Skipped." if ok else "Nothing playing."
await interaction.response.send_message(msg, ephemeral=True)
# ---- /myvoice (per-user voice) ----
myvoice_group = app_commands.Group(
name="myvoice",
description="Set or view your personal Fish Audio voice ID.",
allowed_contexts=app_commands.AppCommandContext(
guild=True, dm_channel=True, private_channel=True,
),
)
@myvoice_group.command(name="set", description="Set your personal Fish Audio voice ID or link.")
@app_commands.describe(voice_id="Fish Audio voice ID or full voice URL")
async def myvoice_set(self, interaction: discord.Interaction, voice_id: str) -> None:
if await self._deny_if_not_allowed(interaction):
return
clean = voice_id.strip().rstrip("/").split("/")[-1]
if not clean:
await interaction.response.send_message("Voice ID cannot be empty.", ephemeral=True)
return
set_user_voice(interaction.user.id, clean)
await interaction.response.send_message(
f"Your personal voice is now set to {clean}.", ephemeral=True
)
@myvoice_group.command(name="show", description="Show your current personal Fish Audio voice ID.")
async def myvoice_show(self, interaction: discord.Interaction) -> None:
if await self._deny_if_not_allowed(interaction):
return
vid = get_user_voice(interaction.user.id)
if vid:
await interaction.response.send_message(
f"Your personal voice: {vid}", ephemeral=True
)
else:
default_vid = self.config.get_voice_id()
msg = (
f"You don't have a personal voice set (using server default: {default_vid})."
if default_vid else
"You don't have a personal voice set yet. Run /myvoice set <voice_id>!"
)
await interaction.response.send_message(msg, ephemeral=True)
@myvoice_group.command(name="clear", description="Clear your personal voice and use server default.")
async def myvoice_clear(self, interaction: discord.Interaction) -> None:
if await self._deny_if_not_allowed(interaction):
return
set_user_voice(interaction.user.id, None)
await interaction.response.send_message(
"Cleared your personal voice. Using server default now.", ephemeral=True
)
# ---- /voice ----
voice_group = app_commands.Group(
name="voice",
description="Show or change the default Fish Audio voice (owner can set).",
allowed_contexts=app_commands.AppCommandContext(
guild=True, dm_channel=True, private_channel=True,
),
)
@voice_group.command(name="show", description="Show the default Fish Audio voice ID.")
async def voice_show(self, interaction: discord.Interaction) -> None:
vid = self.config.get_voice_id()
msg = f"Default voice: {vid}" if vid else "No default voice configured."
await interaction.response.send_message(msg, ephemeral=True)
@voice_group.command(name="set", description="Set the default Fish Audio voice ID (owner only).")
@app_commands.describe(voice_id="A Fish Audio reference_id or link")
async def voice_set(self, interaction: discord.Interaction, voice_id: str) -> None:
if await self._deny_if_not_owner(interaction):
return
voice_id = voice_id.strip().rstrip("/").split("/")[-1]
if not voice_id:
await interaction.response.send_message("voice_id cannot be empty.", ephemeral=True)
return
self.config.set_voice_id(voice_id)
await interaction.response.send_message(
f"Default voice set to {voice_id}.", ephemeral=True
)
# ---- /whitelist ----
whitelist_group = app_commands.Group(
name="whitelist",
description="Manage the user whitelist (owner only).",
allowed_contexts=app_commands.AppCommandContext(
guild=True, dm_channel=True, private_channel=True,
),
)
@whitelist_group.command(name="add", description="Add a user to the whitelist.")
@app_commands.describe(user="The Discord user to add.")
async def whitelist_add(
self, interaction: discord.Interaction, user: discord.User
) -> None:
if await self._deny_if_not_owner(interaction):
return
if self._is_owner(user.id):
await interaction.response.send_message(
f"{user.mention} is the owner — already always allowed.",
ephemeral=True,
)
return
added = self.config.add_user(user.id)
if not added:
await interaction.response.send_message(
f"{user.mention} is already in the whitelist.", ephemeral=True,
)
return
bot_name = (interaction.client.user.name
if interaction.client.user else "this bot")
welcome = (
f"👋 You can use {bot_name} now!\n\n"
"🎭 Pick your own voice:\n"
"• Copy any voice link from fish.audio"
"• Run /myvoice set <link_or_id>\n\n"
"🎤 In any server I'm in:\n"
"• Join a voice channel\n"
"• /join (summon me) → /say hello (I speak)\n\n"
"💬 In DM (here):\n"
"• Just type text → I speak it in your voice channel\n\n"
"Run /help anytime for the full command list."
)
dm_ok = True
try:
await user.send(welcome)
except (discord.Forbidden, discord.HTTPException):
dm_ok = False
suffix = "" if dm_ok else " (could not DM them — they may have DMs disabled)"
await interaction.response.send_message(
f"Added {user.mention} to the whitelist.{suffix}",
ephemeral=True,
)
@whitelist_group.command(name="remove", description="Remove a user from the whitelist.")
@app_commands.describe(user="The Discord user to remove.")
async def whitelist_remove(
self, interaction: discord.Interaction, user: discord.User
) -> None:
if await self._deny_if_not_owner(interaction):
return
removed = self.config.remove_user(user.id)
msg = (
f"Removed {user.mention} from the whitelist."
if removed else f"{user.mention} is not in the whitelist."
)
await interaction.response.send_message(msg, ephemeral=True)
@whitelist_group.command(name="list", description="List whitelisted users.")
async def whitelist_list(self, interaction: discord.Interaction) -> None:
if await self._deny_if_not_owner(interaction):
return
oid = self._owner_id()
users = self.config.list_users()
owner_line = f"Owner: <@{oid}>" if oid else "Owner: (unknown)"
if not users:
await interaction.response.send_message(
f"{owner_line}\nWhitelist: (empty)", ephemeral=True,
)
return
mentions = "\n".join(f"• <@{u}>" for u in users)
await interaction.response.send_message(
f"{owner_line}\nWhitelisted users:\n{mentions}", ephemeral=True,
)
# ---- /help ----
@app_commands.command(name="help", description="Show how to use this bot.")
@app_commands.allowed_contexts(guilds=True, dms=True, private_channels=True)
async def help_cmd(self, interaction: discord.Interaction) -> None:
oid = self._owner_id()
is_owner = oid is not None and interaction.user.id == oid
lines = [
"discord-fishaudio-TTS — text-to-speech in voice channels via Fish Audio.",
"",
"🎭 Personal Voice",
"• /myvoice set <link_or_id> — set your own Fish Audio voice",
"• /myvoice show — check your current voice",
"• /myvoice clear — reset back to server default",
"",
"🎤 In any server (voice control)",
"• /join [channel] — summon me to a voice channel",
"• /say <text> — I speak (I must be in your voice channel — /join first)",
"• /leave — I disconnect from voice",
"• /skip — stop the current TTS",
"",
"💬 In DM (with me)",
"• Just type any text — I speak it in your voice channel",
"",
"ℹ️  Anywhere",
"• /help — this message",
"• /voice show — show server default voice",
]
if is_owner:
lines += [
"• /voice set <id> — change server default voice (owner)",
"• /whitelist add @user — grant access (owner)",
"• /whitelist remove @user — revoke access (owner)",
"• /whitelist list — show whitelist (owner)",
]
await interaction.response.send_message("\n".join(lines), ephemeral=True)
# ---- DM listener ----
@commands.Cog.listener()
async def on_message(self, message: discord.Message) -> None:
if message.author.bot:
return
if message.guild is not None:
return
if not self._is_allowed(message.author.id):
await message.reply("You are not authorized to use this bot.")
return
if _SLASH_TEXT_RE.match(message.content):
await message.reply(
"💡 That looks like a slash command typed as text. "
"Type / and pick from the popup that appears, instead."
)
return
active_voice = self._effective_voice_id(message.author.id)
if active_voice is None:
await message.reply(
"No voice configured. Run /myvoice set <fish_voice_id> first."
)
return
text = message.content
try:
text = check_text(text, max_len=self.max_text_len)
except ValidationError as e:
await message.reply(str(e))
return
found = self._find_user_voice_anywhere(message.author.id)
if found is None:
await message.reply(
"You're not in a voice channel in any server I'm in."
)
return
guild_id, channel_id = found
bot_ch_id = self.voice_manager.current_channel_id(guild_id)
if bot_ch_id is None:
await message.reply("I'm not in a voice channel. Use /join first.")
return
if bot_ch_id != channel_id:
guild = self.bot.get_guild(guild_id)
bot_ch = guild.get_channel(bot_ch_id) if guild else None
ch_name = bot_ch.name if bot_ch else str(bot_ch_id)
guild_name = guild.name if guild else "the server"
await message.reply(
f"I'm in #{ch_name} of {guild_name}. "
"Run /join from your channel there to bring me over."
)
return
pipeline = self.registry.get_or_create(guild_id)
try:
await pipeline.enqueue(TTSJob(
text=text,
user_id=message.author.id,
guild_id=guild_id,
voice_channel_id=channel_id,
voice_id=active_voice,
))
except asyncio.QueueFull:
await message.reply("Queue is full, try again in a moment.")
return
await message.add_reaction("✅")

*(Make sure `tts_pipeline.py` is already committed first, because `commands.py` imports `get_user_voice` and `set_user_voice` from `tts_pipeline.py`.)*
