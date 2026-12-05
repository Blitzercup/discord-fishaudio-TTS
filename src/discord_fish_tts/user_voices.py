import json
from pathlib import Path
import discord
from discord import app_commands

USER_VOICES_PATH = Path("data/user_voices.json")

def load_user_voices() -> dict[str, str]:
    if not USER_VOICES_PATH.exists():
        return {}
    try:
        return json.loads(USER_VOICES_PATH.read_text(encoding="utf-8"))
    except Exception:
        return {}

def save_user_voices(data: dict[str, str]) -> None:
    USER_VOICES_PATH.parent.mkdir(parents=True, exist_ok=True)
    USER_VOICES_PATH.write_text(json.dumps(data, indent=2), encoding="utf-8")

def get_user_voice(user_id: int) -> str | None:
    return load_user_voices().get(str(user_id))

class UserVoiceGroup(app_commands.Group):
    def __init__(self, config_store):
        super().__init__(name="myvoice", description="Set your personal Fish Audio voice ID")
        self.config_store = config_store

    def _is_allowed(self, interaction: discord.Interaction) -> bool:
        uid = interaction.user.id
        owner_id = getattr(self.config_store, "owner_id", None)
        whitelist = getattr(self.config_store, "whitelist", set())
        return uid == owner_id or uid in whitelist or str(uid) in whitelist

    @app_commands.command(name="set", description="Set your personal Fish Audio voice ID")
    @app_commands.describe(voice_id="Paste the Fish Audio voice link or ID")
    async def set_voice(self, interaction: discord.Interaction, voice_id: str):
        if not self._is_allowed(interaction):
            await interaction.response.send_message("You are not whitelisted to use this bot.", ephemeral=True)
            return
        clean_id = voice_id.strip().rstrip("/").split("/")[-1]
        voices = load_user_voices()
        voices[str(interaction.user.id)] = clean_id
        save_user_voices(voices)
        await interaction.response.send_message(f"Your personal voice is now set to `{clean_id}`.", ephemeral=True)

    @app_commands.command(name="show", description="Check your current personal voice ID")
    async def show_voice(self, interaction: discord.Interaction):
        vid = get_user_voice(interaction.user.id)
        if vid:
            await interaction.response.send_message(f"Your personal voice ID is `{vid}`.", ephemeral=True)
        else:
            await interaction.response.send_message("No personal voice set (using server default).", ephemeral=True)

    @app_commands.command(name="clear", description="Reset back to the default voice")
    async def clear_voice(self, interaction: discord.Interaction):
        voices = load_user_voices()
        voices.pop(str(interaction.user.id), None)
        save_user_voices(voices)
        await interaction.response.send_message("Cleared your personal voice.", ephemeral=True)
                        
