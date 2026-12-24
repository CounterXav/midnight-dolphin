"""Midnight Dolphin skin tracker for Hypixel SkyBlock.

Setup:
    pip install discord.py aiohttp nbtlib
    set the environment variables DISCORD_TOKEN (HYPIXEL_API_KEY is optional)
    python midnight_dolphin_bot.py
"""
import asyncio
import base64
import gzip
import io
import json
import os
import time
from collections import Counter
from pathlib import Path

import aiohttp
import discord
import nbtlib
from discord import app_commands
from discord.ext import tasks

ITEM_ID = "PET_SKIN_DOLPHIN_MIDNIGHT"   # unapplied skin
PET_SKIN = "DOLPHIN_MIDNIGHT"           # skin applied to a pet
API = "https://api.hypixel.net/v2"
COFL = "https://sky.coflnet.com/api"   # past sales data
DB_FILE = Path("dolphins.json")
STOCK = 10_000   # Fire Sale stock of the skin
FOCUSED = True   # only scan likely owners; False also crawls guilds and every co-op
HAS_KEY = bool(os.environ.get("HYPIXEL_API_KEY"))  # optional

# players: uuid -> last scan time (0 = never)
# copies:  item/pet uuid -> {"owner": uuid, "kind": str, "count": int}
db = {"players": {}, "copies": {}}
if DB_FILE.exists():
    db = json.loads(DB_FILE.read_text())
if "partners" not in db:  # first run: re-read past sales to mark every trader
    db["partners"] = []
    db["history_done"] = []


def save():
    tmp = DB_FILE.with_suffix(".tmp")
    text = json.dumps(db)
    for _ in range(5):
        try:
            tmp.write_text(text)
            tmp.replace(DB_FILE)
            return
        except PermissionError:  # e.g. OneDrive or antivirus has the file open
            time.sleep(0.2)
    print("dolphins.json is locked, will try saving again on the next scan")


# Rescan known owners first if their skins have no profile recorded yet
for c in db["copies"].values():
    if "profile" not in c:
        db["players"][c["owner"]] = 0


def record(key, owner, kind, count=1, info=None):
    # Keyed by item UUID, so the same copy is never counted twice.
    db["copies"][key] = {"owner": owner, "kind": kind, "count": count, **(info or {})}
    db["players"].setdefault(owner, 0)


def mark_likely(uuid):
    """Someone seen holding or trading the skin, or added with /add."""
    db["players"].setdefault(uuid, 0)
    likely = db.setdefault("likely", [])
    if uuid not in likely:
        likely.append(uuid)


def queue():
    """The players who are eligible for scanning."""
    if not FOCUSED:
        return list(db["players"])
    wanted = {c["owner"] for c in db["copies"].values()}
    wanted.update(db.get("likely", []), db["partners"])
    return [u for u in db["players"] if u in wanted]


def is_applied(c):
    return c["kind"] == "applied" or c.get("applied", False)


# ---------- Item parsing ----------

def walk(node):
    """Yield every dict nested anywhere inside node."""
    if isinstance(node, dict):
        yield node
        for value in node.values():
            yield from walk(value)
    elif isinstance(node, list):
        for value in node:
            yield from walk(value)


def decode(blob):
    raw = gzip.decompress(base64.b64decode(blob))
    return nbtlib.File.parse(io.BytesIO(raw))


def skins_in_blob(blob, fallback_key):
    """Return [(key, kind, count)] for Midnight Dolphins in an inventory blob."""
    found = []
    for n, item in enumerate(walk(decode(blob))):
        extra = item.get("tag", {}).get("ExtraAttributes")
        if not extra:
            continue
        key = str(extra.get("uuid", f"{fallback_key}:{n}"))
        if str(extra.get("id", "")) == ITEM_ID:
            found.append((key, "unapplied", int(item.get("Count", 1))))
        elif "petInfo" in extra:
            pet = json.loads(str(extra["petInfo"]))
            if pet.get("skin") == PET_SKIN:
                key = pet.get("uniqueId") or pet.get("uuid") or key
                found.append((key, "applied", 1))
    return found


# ---------- API ----------

class RateLimited(Exception):
    def __init__(self, seconds):
        super().__init__(f"Request limit reached, resets in {seconds / 3600:.1f} hours.")
        self.seconds = seconds


class Bot(discord.Client):
    def __init__(self):
        super().__init__(intents=discord.Intents.default())
        self.tree = app_commands.CommandTree(self)
        self.http_session = None
        self.lock = asyncio.Lock()

    async def setup_hook(self):
        print("Player scanning:", "ON, key ends " + os.environ["HYPIXEL_API_KEY"][-4:] if HAS_KEY else "OFF, no key found")
        self.http_session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=30))
        await self.tree.sync()
        scan_ended.start()
        scan_active.start()
        import_history.start()
        if HAS_KEY:  # profile lookups are the only part that needs a key
            scan_players.start()

    async def get_json(self, url, key=False):
        headers = {"API-Key": os.environ["HYPIXEL_API_KEY"]} if key else {}
        for _ in range(3):
            async with self.http_session.get(url, headers=headers) as r:
                reset = int(r.headers.get("RateLimit-Reset", 60))
                if r.status == 429:
                    if reset > 600:  # don't hold everything up through a long limit
                        raise RateLimited(reset)
                    print(f"Rate limited, waiting {reset + 1}s: {url}")
                    await asyncio.sleep(reset + 1)
                    continue
                r.raise_for_status()
                data = await r.json()
                if r.headers.get("RateLimit-Remaining") == "0" and reset <= 600:
                    await asyncio.sleep(reset + 1)
                return data
        raise RuntimeError("Rate limited, try again later")


bot = Bot()


async def scan_player(uuid):
    """Rescan all of a player's profiles. Returns False if inventories are hidden."""
    data = await bot.get_json(f"{API}/skyblock/profiles?uuid={uuid}", key=True)
    found, saw_inventory, where, coop = [], False, {}, set()
    for profile in data.get("profiles") or []:
        member = profile.get("members", {}).get(uuid, {})
        pid = profile["profile_id"]
        start = len(found)
        info = {"profile": profile.get("cute_name", "?"),
                "mode": profile.get("game_mode", "normal")}

        coop.update(profile.get("members", {}))

        for i, pet in enumerate(member.get("pets_data", {}).get("pets", [])):
            if pet.get("skin") == PET_SKIN:
                key = pet.get("uniqueId") or pet.get("uuid") or f"{pid}:{uuid}:{i}"
                found.append((key, "applied", 1))

        # Inventories, ender chest, backpacks, vault etc. are {"data": base64}
        for j, node in enumerate(walk(member.get("inventory", {}))):
            if isinstance(node.get("data"), str):
                saw_inventory = True
                try:
                    found += skins_in_blob(node["data"], f"{pid}:{uuid}:{j}")
                except Exception as e:
                    print(f"Could not read an inventory of {uuid}: {e}")

        for key, _, _ in found[start:]:
            where[key] = info

    # Replace old records. Keep old loose skins if inventories are hidden.
    for key, c in list(db["copies"].items()):
        if c["owner"] == uuid and (saw_inventory or c["kind"] == "applied"):
            del db["copies"][key]
    if not saw_inventory:  # say why the profile can't be shown
        for c in db["copies"].values():
            if c["owner"] == uuid and "profile" not in c:
                c["profile"] = "inventory hidden"
    for key, kind, count in found:
        record(key, uuid, kind, count, where[key])
    db["players"][uuid] = int(time.time())

    # Queue co-op members. In focused mode, only those of likely owners count.
    wanted = found or uuid in db.get("likely", [])
    for other in coop - {uuid}:
        db["players"].setdefault(other, 0)
        if wanted and other not in db["partners"]:
            db["partners"].append(other)

    if FOCUSED:
        return saw_inventory

    # Queue guildmates. One lookup covers the whole guild.
    checked = db.setdefault("guild_checked", [])
    if uuid not in checked:
        try:
            g = await bot.get_json(f"{API}/guild?player={uuid}", key=True)
            for m in (g.get("guild") or {}).get("members", []):
                db["players"].setdefault(m["uuid"], 0)
                if m["uuid"] not in checked:
                    checked.append(m["uuid"])
            if uuid not in checked:  # player has no guild
                checked.append(uuid)
        except Exception as e:
            print(f"Guild lookup failed for {uuid}: {e}")
    return saw_inventory


# ---------- Background discovery ----------

def check_auction(auction, owner, kind):
    blob = auction.get("item_bytes")
    if isinstance(blob, dict):
        blob = blob.get("data")
    if not (blob and owner):
        return False
    matches = skins_in_blob(blob, auction.get("auction_id", auction.get("uuid")))
    for key, found, count in matches:
        record(key, owner, kind, count, {"applied": True} if found == "applied" else None)
    if matches:
        mark_likely(owner)
    return bool(matches)


@tasks.loop(seconds=55)
async def scan_ended():
    try:
        data = await bot.get_json(f"{API}/skyblock/auctions_ended")
        for a in data["auctions"]:
            if check_auction(a, a.get("buyer"), "bought") and a.get("seller"):
                mark_likely(a["seller"])
        save()
    except Exception as e:
        print("Ended auction scan failed:", e)


@tasks.loop(minutes=30)
async def scan_active():
    page, pages = 0, 1
    while page < pages:
        try:
            data = await bot.get_json(f"{API}/skyblock/auctions?page={page}")
            pages = data["totalPages"]
            for a in data["auctions"]:
                # Cheap name filter before decoding
                text = a.get("item_name", "") + a.get("item_lore", "")
                if "Dolphin" in text:
                    check_auction(a, a["auctioneer"], "listed")
        except Exception as e:
            print(f"Auction page {page} failed:", e)
        page += 1
    save()


@tasks.loop(seconds=2)
async def scan_players():
    pool = queue()
    if not pool:
        return
    now = time.time()
    owners = {c["owner"] for c in db["copies"].values()}
    likely = owners | set(db.get("likely", []))
    unknown = {c["owner"] for c in db["copies"].values() if "profile" not in c}

    def priority(u):
        last = db["players"][u]
        if last == 0 and u in unknown:
            return (-1, last)       # owners missing a profile name go first
        if last == 0 and u in likely:
            return (0, last)        # new, and seen trading or holding the skin
        if u in owners and now - last > 24 * 3600:
            return (1, last)        # refresh known owners daily
        if last == 0:
            return (2, last)        # everyone else who is new
        return (3, last)

    uuid = min(pool, key=priority)
    # Nothing new: wait before rescanning anyone (longer in focused mode)
    wait = (24 if FOCUSED else 6) * 3600
    if priority(uuid)[0] == 3 and now - db["players"][uuid] < wait:
        return
    try:
        async with bot.lock:
            print("Scanning", uuid)
            await scan_player(uuid)
            print("Finished", uuid)
    except Exception as e:
        if getattr(e, "status", None) == 403:
            # Leave the player in the queue instead of marking them scanned
            print("Hypixel rejected your API key. Get a new one and restart.")
            await asyncio.sleep(300)
            return
        if isinstance(e, RateLimited):
            print(f"{e} Player scans are paused until then.")
            await asyncio.sleep(e.seconds + 1)
            return
        print(f"Scan failed for {uuid}: {e}")
        db["players"][uuid] = int(time.time())
    save()


@tasks.loop(hours=6)
async def import_history():
    """Queue every seller and bidder from past skin sales listed by SkyCofl."""
    done = db.setdefault("history_done", [])
    seen = set(done)
    try:
        for page in range(20):
            sales = await bot.get_json(
                f"{COFL}/auctions/tag/{ITEM_ID}/sold?page={page}&pageSize=1000")
            new = [s["uuid"] for s in sales if s["uuid"] not in seen]
            if not new:
                break
            for auction_id in new:
                await asyncio.sleep(1.5)  # stay well under SkyCofl's limits
                try:
                    a = await bot.get_json(f"{COFL}/auction/{auction_id}")
                except Exception as e:
                    print(f"History lookup failed: {e}")
                    continue
                people = [a.get("auctioneerId")]
                people += [b.get("bidder") for b in a.get("bids") or []]
                for person in people:
                    if person:
                        mark_likely(person.replace("-", ""))
                seen.add(auction_id)
                done.append(auction_id)
            save()
    except Exception as e:
        print("History import failed:", e)


# ---------- Commands ----------

async def username(uuid):
    names = db.setdefault("names", {})
    if uuid not in names:
        try:
            data = await bot.get_json(
                f"https://sessionserver.mojang.com/session/minecraft/profile/{uuid}")
            names[uuid] = data["name"]
        except Exception:
            return uuid  # not saved, so it's retried next time
    return names[uuid]


@bot.tree.command(description="Add a player to the tracker and scan them")
async def add(interaction: discord.Interaction, name: str):
    if not HAS_KEY:
        await interaction.response.send_message(
            "/add needs a Hypixel API key. Auction tracking still works.")
        return
    await interaction.response.defer()
    try:
        data = await bot.get_json(
            f"https://api.mojang.com/users/profiles/minecraft/{name}")
        uuid = data["id"]
        mark_likely(uuid)
        async with bot.lock:
            visible = await scan_player(uuid)
        save()
    except Exception as e:
        await interaction.followup.send(f"Couldn't scan that player: {e}")
        return
    total = sum(c["count"] for c in db["copies"].values() if c["owner"] == uuid)
    note = "" if visible else " (inventory API is off, so this may be incomplete)"
    await interaction.followup.send(f"{data['name']}: {total} found{note}")


@bot.tree.command(description="Who holds the most Midnight Dolphin skins")
async def leaderboard(interaction: discord.Interaction):
    await interaction.response.defer()
    totals, applied = Counter(), Counter()
    for c in db["copies"].values():
        totals[c["owner"]] += c["count"]
        if is_applied(c):
            applied[c["owner"]] += c["count"]

    if not totals:
        await interaction.followup.send("Nothing found yet. Give the auction scans some time.")
        return

    profiles = {}
    for c in db["copies"].values():
        label = (c.get("profile", "unknown profile"), c.get("mode"))
        profiles.setdefault(c["owner"], Counter())[label] += c["count"]

    red, reset = "\u001b[31m", "\u001b[0m"
    lines = []
    for rank, (uuid, n) in enumerate(totals.most_common(), 1):
        name = await username(uuid)
        held = profiles[uuid]
        if any(mode == "ironman" for _, mode in held):
            name = f"{red}{name}{reset}"
        detail = ", ".join(
            f"{p}{' [IRONMAN]' if mode == 'ironman' else ''} {count}"
            for (p, mode), count in held.most_common())
        lines.append(f"{rank}. {name}: {n} ({applied[uuid]} applied) | {detail}")

    # Each copy is subtracted once, even if it is both ironman and applied
    blocked = sum(c["count"] for c in db["copies"].values()
                  if is_applied(c) or c.get("mode") == "ironman")
    unchecked = sum(c["count"] for c in db["copies"].values()
                    if not is_applied(c) and "mode" not in c)

    times = [db["players"][u] for u in queue()]
    header = (f"Midnight Dolphin holders: {sum(totals.values())} copies found "
              f"across {len(totals)} players\n"
              f"{sum(t > 0 for t in times):,} players scanned, "
              f"{sum(t == 0 for t in times):,} still waiting\n"
              f"Past sales from SkyCofl: <https://sky.coflnet.com/data>\n"
              f"Most you could still buy: {STOCK - blocked:,} "
              f"({STOCK:,} minus {blocked:,} ironman or applied)\n"
              f"{unchecked:,} found copies have no known profile, so some may be ironman")
    await interaction.followup.send(header)

    # Colour only works inside an ansi code block; split to fit Discord's limit
    chunks, block = [], ""
    for line in lines:
        if block and len(block) + len(line) > 1900:
            chunks.append(block)
            block = ""
        block += line + "\n"
    chunks.append(block)

    for chunk in chunks[:5]:
        await interaction.followup.send(f"```ansi\n{chunk}```")
    if len(chunks) > 5:  # too long for chat, so attach the whole list too
        plain = "\n".join(lines).replace(red, "").replace(reset, "")
        await interaction.followup.send(
            file=discord.File(io.BytesIO(plain.encode()), filename="leaderboard.txt"))


bot.run(os.environ["DISCORD_TOKEN"])
