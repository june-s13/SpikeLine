"""Synthetic raw data with the same layout and quirks as the Kaggle VCT export.

The committed real sample (data/sample) covers two events; this generator adds a small,
deterministic dataset built to hit every edge case on purpose: two seasons, one with
the 2021-2022 ("legacy") schemas and one with the 2023+ ("modern") schemas, built from a
round-by-round simulation so every table agrees with every other one, the way the real
data mostly does. It also reproduces each defect found while profiling the real data, so
every handling path in the pipeline runs in CI:

* a team name containing a comma ("Sun, Moon Esports"): quoted CSV fields
* NRG written as "Mega Minors" in team columns from 2023: reviewed name correction
* the maps_scores attacker/defender split swapped in about half the games: side inference
* a Bo1 series whose score is recorded in rounds (13-9): series score normalization
* an exact duplicate scoreboard row: deduplication
* a player handle that maps to two IDs: ambiguous identity left unresolved
* the game registry listing an unplayed decider map (2023+ behaviour)
* clutch kills listed twice in the highlights table ('2k' and '1v2')
"""

from __future__ import annotations

import csv
import random
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path

ROLE_AGENTS = {
    "duelist": ["Jett", "Raze", "Neon", "Reyna"],
    "initiator": ["Sova", "Fade", "Skye", "KAY/O"],
    "controller": ["Omen", "Viper", "Astra", "Harbor"],
    "sentinel": ["Killjoy", "Cypher", "Chamber", "Sage"],
}
ROLES = ["duelist", "initiator", "controller", "sentinel", "initiator"]
MAP_POOL = ["Ascent", "Bind", "Haven", "Lotus", "Split", "Sunset", "Icebox"]
LOSS_METHOD = {
    "Elimination": "Eliminated",
    "Detonated": "Failed Defused",
    "Defused": "Detonated Denied",
    "Time Expiry (No Plant)": "Time Expiry (Failed to Plant)",
}
WIN_LOSS_COUNT_COLUMNS = [
    "Elimination",
    "Detonated",
    "Defused",
    "Time Expiry (No Plant)",
    "Eliminated",
    "Defused Failed",
    "Detonation Denied",
    "Time Expiry (Failed to Plant)",
]
COUNT_COLUMN_FOR = {
    "Elimination": "Elimination",
    "Detonated": "Detonated",
    "Defused": "Defused",
    "Time Expiry (No Plant)": "Time Expiry (No Plant)",
    "Eliminated": "Eliminated",
    "Failed Defused": "Defused Failed",
    "Detonated Denied": "Detonation Denied",
    "Time Expiry (Failed to Plant)": "Time Expiry (Failed to Plant)",
}

SEASONS = {
    2022: {
        "legacy": True,
        "tournament": ("Champions Tour Fixture Stage 1: Challengers", 9101),
        "stage": ("Playoffs", 9201),
        "teams": [
            ("Alpha Wolves", 9001, "AW"),
            ("Sun, Moon Esports", 9002, "SME"),
            ("Crimson Tide GG", 9003, "CTG"),
            ("Nova Kings", 9004, "NK"),
        ],
    },
    2024: {
        "legacy": False,
        "tournament": ("Champions Tour 2024: Fixture League", 9102),
        "stage": ("Playoffs", 9202),
        "teams": [
            ("NRG", 1034, "NRG"),
            ("Sun, Moon Esports", 9002, "SME"),
            ("Crimson Tide GG", 9003, "CTG"),
            ("Nova Kings", 9004, "NK"),
        ],
    },
}
MATCH_TYPES = [("Semifinals", 1), ("Grand Final", 2), ("Showmatch", 3)]
# How NRG's name is written in team columns from 2023 (the real upstream defect).
SOURCE_TEAM_ALIAS = {"NRG": "Mega Minors"}


@dataclass
class Player:
    name: str
    player_id: int
    team: str
    agent: str


@dataclass
class Team:
    name: str
    team_id: int
    abbr: str
    players: list[Player] = field(default_factory=list)


@dataclass
class Tables:
    """Collects rows per output file, then writes them as CSV."""

    rows: dict[str, list[list]] = field(default_factory=lambda: defaultdict(list))
    headers: dict[str, list[str]] = field(default_factory=dict)

    def add(self, path: str, header: list[str], row: list) -> None:
        self.headers.setdefault(path, header)
        self.rows[path].append(["" if v is None else v for v in row])

    def write(self, root: Path) -> None:
        for path, header in self.headers.items():
            out = root / path
            out.parent.mkdir(parents=True, exist_ok=True)
            with open(out, "w", newline="", encoding="utf-8") as fh:
                writer = csv.writer(fh, quoting=csv.QUOTE_MINIMAL, lineterminator="\n")
                writer.writerow(header)
                writer.writerows(self.rows[path])


def _pct(x: float) -> str:
    return f"{round(x * 100)}%"


def _reported_split(wins: list[int], swap: bool) -> tuple[int, int]:
    """(attack, defense) wins as the source reports them; swapped when `swap` is set."""
    attack, defense = wins
    return (defense, attack) if swap else (attack, defense)


def _src_team(name: str, season: int) -> str:
    """Team name as the scraper writes it in team columns."""
    return SOURCE_TEAM_ALIAS.get(name, name) if season >= 2023 else name


def _simulate_rounds(rng: random.Random, a_starts_attack: bool) -> list[dict]:
    rounds, a, b, n = [], 0, 0, 0
    while True:
        n += 1
        if n <= 12:
            a_attack = a_starts_attack
        elif n <= 24:
            a_attack = not a_starts_attack
        else:
            a_attack = a_starts_attack if (n - 25) % 2 == 0 else not a_starts_attack
        a_wins = rng.random() < (0.53 if a_attack else 0.47)
        winner_attacked = a_attack if a_wins else not a_attack
        x = rng.random()
        if winner_attacked:
            method = "Detonated" if x < 0.45 else "Elimination"
        else:
            method = "Defused" if x < 0.35 else ("Time Expiry (No Plant)" if x < 0.45 else "Elimination")
        rounds.append({"n": n, "a_attack": a_attack, "winner": "a" if a_wins else "b", "method": method})
        a, b = a + a_wins, b + (not a_wins)
        if n <= 24 and (a == 13 or b == 13):
            break
        if n > 24 and abs(a - b) >= 2:
            break
        if n >= 40:  # safety stop for a pathological overtime
            break
    return rounds


def _kill_events(rng: random.Random, rnd: dict, team_a: Team, team_b: Team) -> list[tuple]:
    """(killer_team, killer, victim_team, victim) events in kill order for one round."""
    winner, loser = (team_a, team_b) if rnd["winner"] == "a" else (team_b, team_a)
    winner_kills = 5 if rnd["method"] == "Elimination" else rng.randint(2, 4)
    loser_kills = rng.randint(0, 4)
    victims_of_winner = rng.sample(loser.players, winner_kills)
    victims_of_loser = rng.sample(winner.players, loser_kills)
    events = [(winner, rng.choice(winner.players), loser, v) for v in victims_of_winner]
    events += [(loser, rng.choice(loser.players), winner, v) for v in victims_of_loser]
    rng.shuffle(events)
    return events


def _write_season(
    root: Path, season: int, spec: dict, rng: random.Random, t: Tables, all_ids: Tables, next_ids: dict
) -> None:
    legacy = spec["legacy"]
    tournament, tournament_id = spec["tournament"]
    stage, stage_id = spec["stage"]
    sdir = f"vct_{season}"

    # ---------------------------------------------------------------- teams and players
    teams: list[Team] = []
    for name, team_id, abbr in spec["teams"]:
        team = Team(name, team_id, abbr)
        used: set[str] = set()  # an agent can be played by only one player per team
        for i, role in enumerate(ROLES):
            handle = f"{abbr.lower()}{['Ace', 'Blitz', 'Echo', 'Wall', 'Scout'][i]}"
            agent = rng.choice([a for a in ROLE_AGENTS[role] if a not in used])
            used.add(agent)
            team.players.append(Player(handle, team_id * 10 + i, name, agent))
        teams.append(team)
    roster = [p for tm in teams for p in tm.players]

    ids_players = [(p.name, p.player_id) for p in roster]
    if legacy:  # a handle shared by two different IDs: must stay unresolved
        ids_players.append((roster[0].name, roster[0].player_id + 100000))
    for name, pid in ids_players:
        t.add(f"{sdir}/ids/players_ids.csv", ["Player", "Player ID"], [name, pid])
        all_ids.add("all_ids/all_players_ids.csv", ["Player", "Player ID"], [name, pid])
    for tm in teams:
        t.add(f"{sdir}/ids/teams_ids.csv", ["Team", "Team ID"], [tm.name, tm.team_id])
        t.add(f"{sdir}/matches/team_mapping.csv", ["Abbreviated", "Full Name"], [tm.abbr, tm.name])
        all_ids.add("all_ids/all_teams_ids.csv", ["Team", "Team ID"], [tm.name, tm.team_id])
        all_ids.add("all_ids/all_teams_mapping.csv", ["Abbreviated", "Full Name"], [tm.abbr, tm.name])

    tsm_header = ["Tournament", "Tournament ID", "Stage", "Stage ID", "Match Type", "Match Type ID"]
    t.add(
        f"{sdir}/ids/tournaments_stages_match_types_ids.csv",
        tsm_header,
        [tournament, tournament_id, "All Stages", "", "All Match Types", ""],
    )  # rollup row
    for mt, mt_suffix in MATCH_TYPES:
        row = [tournament, tournament_id, stage, stage_id, mt, season * 10 + mt_suffix]
        t.add(f"{sdir}/ids/tournaments_stages_match_types_ids.csv", tsm_header, row)
        all_ids.add("all_ids/all_tournaments_stages_match_types_ids.csv", [*tsm_header, "Year"], [*row, season])

    # ---------------------------------------------------------------- schedule
    schedule = [("Semifinals", teams[0], teams[1], 3), ("Semifinals", teams[2], teams[3], 3)]
    if legacy:
        schedule.append(("Showmatch", teams[0], teams[3], 1))

    player_totals: dict[tuple, dict] = defaultdict(lambda: defaultdict(float))
    picked_agents_v1: dict[tuple, list[int]] = defaultdict(lambda: [0, 0])
    map_side_totals: dict[str, list[int]] = defaultdict(lambda: [0, 0, 0])  # attack wins, defense wins, maps
    game_counter = 0
    finalists: list[Team] = []
    duplicated_one_row = False

    def play_match(match_type: str, team_a: Team, team_b: Team, best_of: int) -> Team:
        nonlocal game_counter, duplicated_one_row
        match_id = next_ids["match"]
        next_ids["match"] += 1
        match_name = f"{team_a.name} vs {team_b.name}"
        base = [tournament, stage, match_type, match_name]

        # ---- veto: A ban, B ban, A pick, B pick, A ban, B ban, remaining map is the decider
        if best_of == 3:
            pool = MAP_POOL[:]
            rng.shuffle(pool)
            veto = [
                (team_a, "ban", pool[0]),
                (team_b, "ban", pool[1]),
                (team_a, "pick", pool[2]),
                (team_b, "pick", pool[3]),
                (team_a, "ban", pool[4]),
                (team_b, "ban", pool[5]),
            ]
            for tm, action, mp in veto:
                t.add(
                    f"{sdir}/matches/draft_phase.csv",
                    ["Tournament", "Stage", "Match Type", "Match Name", "Team", "Action", "Map"],
                    [*base, _src_team(tm.name, season), action, mp],
                )
            maps = [pool[2], pool[3], pool[6]]
        else:
            maps = [rng.choice(MAP_POOL)]

        wins = {"a": 0, "b": 0}
        series_player: dict[tuple, dict] = defaultdict(lambda: defaultdict(float))
        for map_name in maps:
            played = wins["a"] < (best_of // 2 + 1) and wins["b"] < (best_of // 2 + 1)
            game_id = next_ids["game"]
            next_ids["game"] += 1
            reg_row = [tournament, tournament_id, stage, stage_id, match_type, match_name, match_id, map_name, game_id]
            # Since 2023 the registry also lists the unplayed decider of a 2-0.
            if played or not legacy:
                t.add(
                    f"{sdir}/ids/tournaments_stages_matches_games_ids.csv",
                    [
                        "Tournament",
                        "Tournament ID",
                        "Stage",
                        "Stage ID",
                        "Match Type",
                        "Match Name",
                        "Match ID",
                        "Map",
                        "Game ID",
                    ],
                    reg_row,
                )
                mt_id = season * 10 + dict(MATCH_TYPES)[match_type]
                all_ids.add(
                    "all_ids/all_matches_games_ids.csv",
                    [
                        "Tournament",
                        "Tournament ID",
                        "Stage",
                        "Stage ID",
                        "Match Type",
                        "Match Type ID",
                        "Match Name",
                        "Match ID",
                        "Map",
                        "Game ID",
                        "Year",
                    ],
                    [
                        tournament,
                        tournament_id,
                        stage,
                        stage_id,
                        match_type,
                        mt_id,
                        match_name,
                        match_id,
                        map_name,
                        game_id,
                        season,
                    ],
                )
            if not played:
                continue
            game_counter += 1
            mbase = [*base, map_name]
            t.add(f"{sdir}/matches/maps_played.csv", ["Tournament", "Stage", "Match Type", "Match Name", "Map"], mbase)
            a_starts_attack = rng.random() < 0.5
            rounds = _simulate_rounds(rng, a_starts_attack)

            # Per-player tallies per side for this game.
            stats: dict[tuple, dict] = defaultdict(lambda: defaultdict(int))
            score = {"a": 0, "b": 0}
            side_wins = {"a": [0, 0], "b": [0, 0]}  # regulation [attack, defense] wins
            ot_wins = {"a": 0, "b": 0}
            method_counts: dict[tuple, dict] = defaultdict(lambda: defaultdict(int))
            eco_counts: dict[tuple, list[int]] = defaultdict(lambda: [0, 0])
            multi = defaultdict(lambda: defaultdict(int))
            clutch = defaultdict(lambda: defaultdict(int))
            pairs: dict[tuple, int] = defaultdict(int)
            first_pairs: dict[tuple, int] = defaultdict(int)
            plants = defaultdict(int)
            defuses = defaultdict(int)

            for rnd in rounds:
                n = rnd["n"]
                side_of = {
                    "a": "attack" if rnd["a_attack"] else "defend",
                    "b": "defend" if rnd["a_attack"] else "attack",
                }
                team_of = {"a": team_a, "b": team_b}
                w = rnd["winner"]
                lose = "b" if w == "a" else "a"
                score[w] += 1
                if n <= 24:
                    side_wins[w][0 if side_of[w] == "attack" else 1] += 1
                else:
                    ot_wins[w] += 1
                map_side_totals[map_name][0 if side_of[w] == "attack" else 1] += 1 if n <= 24 else 0

                # outcomes
                for slot, outcome, method in ((w, "Win", rnd["method"]), (lose, "Loss", LOSS_METHOD[rnd["method"]])):
                    t.add(
                        f"{sdir}/matches/win_loss_methods_round_number.csv",
                        [
                            "Tournament",
                            "Stage",
                            "Match Type",
                            "Match Name",
                            "Map",
                            "Round Number",
                            "Team",
                            "Method",
                            "Outcome",
                        ],
                        [*mbase, n, _src_team(team_of[slot].name, season), method, outcome],
                    )
                    method_counts[slot][COUNT_COLUMN_FOR[method]] += 1
                attacker = "a" if rnd["a_attack"] else "b"
                if rnd["method"] in ("Detonated", "Defused"):
                    plants[rng.choice(team_of[attacker].players).name] += 1
                if rnd["method"] == "Defused":
                    defuses[rng.choice(team_of["b" if attacker == "a" else "a"].players).name] += 1

                # economy
                for slot in ("a", "b"):
                    tm = team_of[slot]
                    if legacy:
                        if n in (1, 13):
                            label = "Eco: 0-5k"
                        else:
                            label = rng.choices(
                                ["Eco: 0-5k", "Semi-eco: 5-10k", "Semi-buy: 10-20k", "Full buy: 20k+"],
                                weights=[1, 1, 2, 6],
                            )[0]
                        value, remaining = "", ""
                    else:
                        if n in (1, 13):
                            v, label = rng.choice([3800.0, 3900.0, 4000.0]), "Pistol"
                        else:
                            v = rng.choices(
                                [
                                    rng.randint(10, 99) * 100.0,
                                    rng.randint(100, 179) * 100.0,
                                    rng.randint(180, 260) * 100.0,
                                ],
                                weights=[2, 2, 6],
                            )[0]
                            label = "Eco" if v < 10000 else ("Half Buy" if v < 18000 else "Full Buy")
                        value, remaining = f"{v:.1f}", f"{rng.randint(0, 30) * 100:.1f}"
                    t.add(
                        f"{sdir}/matches/eco_rounds.csv",
                        [
                            "Tournament",
                            "Stage",
                            "Match Type",
                            "Match Name",
                            "Map",
                            "Round Number",
                            "Team",
                            "Loadout Value",
                            "Remaining Credits",
                            "Type",
                            "Outcome",
                        ],
                        [
                            *mbase,
                            n,
                            _src_team(tm.name, season),
                            value,
                            remaining,
                            label,
                            "Win" if slot == w else "Loss",
                        ],
                    )
                    eco_counts[(slot, label)][0] += 1
                    eco_counts[(slot, label)][1] += int(slot == w)
                    if not legacy:
                        side_label = "Attack" if side_of[slot] == "attack" else "Defense"
                        for p in tm.players:
                            t.add(
                                f"{sdir}/matches/player_loadouts.csv",
                                [
                                    "Tournament",
                                    "Stage",
                                    "Match Type",
                                    "Match",
                                    "Map",
                                    "Round",
                                    "Team",
                                    "Player",
                                    "Side",
                                    "Agent",
                                    "Credits Spent",
                                    "Credits Remaining",
                                    "Armor",
                                    "Weapon",
                                ],
                                [
                                    *mbase,
                                    n,
                                    _src_team(tm.name, season),
                                    p.name,
                                    side_label,
                                    p.agent.lower(),
                                    rng.randint(5, 45) * 100,
                                    rng.randint(0, 20) * 100,
                                    "Heavy Shields" if n not in (1, 13) else "No armor",
                                    "Vandal" if n not in (1, 13) else "Classic",
                                ],
                            )

                # kills
                events = _kill_events(rng, rnd, team_a, team_b)
                round_kills: dict[str, list[Player]] = defaultdict(list)
                for i, (k_team, killer, v_team, victim) in enumerate(events):
                    k_side = side_of["a" if k_team is team_a else "b"]
                    v_side = side_of["a" if v_team is team_a else "b"]
                    for sd in ("both", k_side):
                        stats[(killer.name, sd)]["kills"] += 1
                    for sd in ("both", v_side):
                        stats[(victim.name, sd)]["deaths"] += 1
                    if i == 0:
                        for sd in ("both", k_side):
                            stats[(killer.name, sd)]["fk"] += 1
                        for sd in ("both", v_side):
                            stats[(victim.name, sd)]["fd"] += 1
                        first_pairs[(killer.name, victim.name)] += 1
                    pairs[(killer.name, victim.name)] += 1
                    round_kills[killer.name].append(victim)
                for slot in ("a", "b"):
                    for p in team_of[slot].players:
                        for sd in ("both", side_of[slot]):
                            stats[(p.name, sd)]["rounds"] += 1
                            stats[(p.name, sd)]["assists"] += int(rng.random() < 0.25)
                            stats[(p.name, sd)]["kast"] += int(rng.random() < 0.72)
                # highlights: multi-kills, and some of the winners' multi-kills also as clutches
                by_name = {p.name: p for p in roster}
                for killer_name, victims in round_kills.items():
                    k = len(victims)
                    if k < 2:
                        continue
                    killer = by_name[killer_name]
                    k_team = team_a if killer.team == team_a.name else team_b
                    v_team = team_b if k_team is team_a else team_a
                    multi[killer_name][f"{k}k"] += 1
                    kill_types = [f"{k}k"]
                    is_winner = (k_team is team_a) == (w == "a")
                    if is_winner and rng.random() < 0.3:
                        kill_types.append(f"1v{k}")
                        clutch[killer_name][f"1v{k}"] += 1
                    for kt in kill_types:
                        for v in victims:
                            t.add(
                                f"{sdir}/matches/rounds_kills.csv",
                                [
                                    "Tournament",
                                    "Stage",
                                    "Match Type",
                                    "Match Name",
                                    "Map",
                                    "Round Number",
                                    "Eliminator Team",
                                    "Eliminator",
                                    "Eliminator Agent",
                                    "Eliminated Team",
                                    "Eliminated",
                                    "Eliminated Agent",
                                    "Kill Type",
                                ],
                                [
                                    *mbase,
                                    n,
                                    _src_team(k_team.name, season),
                                    killer.name,
                                    killer.agent.lower(),
                                    _src_team(v_team.name, season),
                                    v.name,
                                    v.agent.lower(),
                                    kt,
                                ],
                            )

            # ---- map score; the reported attack/defense split is swapped in odd games,
            # reproducing the upstream defect that side inference corrects.
            swap = game_counter % 2 == 1

            (aa, ad), (ba, bd) = (_reported_split(side_wins[slot], swap) for slot in ("a", "b"))
            minutes = 30 + len(rounds) + rng.randint(0, 15)
            duration = (
                f"{minutes // 60}:{minutes % 60:02d}:{rng.randint(0, 59):02d}"
                if minutes >= 60
                else f"{minutes}:{rng.randint(0, 59):02d}"
            )
            t.add(
                f"{sdir}/matches/maps_scores.csv",
                [
                    "Tournament",
                    "Stage",
                    "Match Type",
                    "Match Name",
                    "Map",
                    "Team A",
                    "Team A Score",
                    "Team A Attacker Score",
                    "Team A Defender Score",
                    "Team A Overtime Score",
                    "Team B",
                    "Team B Score",
                    "Team B Attacker Score",
                    "Team B Defender Score",
                    "Team B Overtime Score",
                    "Duration",
                ],
                [
                    *mbase,
                    _src_team(team_a.name, season),
                    score["a"],
                    aa,
                    ad,
                    ot_wins["a"] or "",
                    _src_team(team_b.name, season),
                    score["b"],
                    ba,
                    bd,
                    ot_wins["b"] or "",
                    duration,
                ],
            )
            map_side_totals[map_name][2] += 1
            map_winner = "a" if score["a"] > score["b"] else "b"
            wins[map_winner] += 1

            # ---- scoreboards (both / attack / defend) and per-map player tables
            for slot, tm in (("a", team_a), ("b", team_b)):
                opp = team_b if slot == "a" else team_a
                won = slot == map_winner
                for p in tm.players:
                    for sd in ("both", "attack", "defend"):
                        st = stats[(p.name, sd)]
                        r_ = max(st["rounds"], 1)
                        acs = int(st["kills"] * 150 / r_ + st["assists"] * 25 / r_ + 60)
                        rating = round(0.55 + st["kills"] / max(st["deaths"], 1) * 0.45 + rng.random() * 0.1, 2)
                        row = [
                            *mbase,
                            p.name,
                            _src_team(tm.name, season),
                            p.agent.lower(),
                            rating,
                            acs,
                            st["kills"],
                            st["deaths"],
                            st["assists"],
                            st["kills"] - st["deaths"],
                            _pct(st["kast"] / r_),
                            int(acs * 0.65),
                            _pct(0.15 + rng.random() * 0.2),
                            st["fk"],
                            st["fd"],
                            st["fk"] - st["fd"],
                            sd,
                        ]
                        t.add(
                            f"{sdir}/matches/overview.csv",
                            [
                                "Tournament",
                                "Stage",
                                "Match Type",
                                "Match Name",
                                "Map",
                                "Player",
                                "Team",
                                "Agents",
                                "Rating",
                                "Average Combat Score",
                                "Kills",
                                "Deaths",
                                "Assists",
                                "Kills - Deaths (KD)",
                                "Kill, Assist, Trade, Survive %",
                                "Average Damage Per Round",
                                "Headshot %",
                                "First Kills",
                                "First Deaths",
                                "Kills - Deaths (FKD)",
                                "Side",
                            ],
                            row,
                        )
                        if legacy and not duplicated_one_row and sd == "both":
                            t.add(f"{sdir}/matches/overview.csv", [], row)  # exact duplicate row
                            duplicated_one_row = True
                        for key in ("kills", "deaths", "assists", "fk", "fd", "rounds"):
                            series_player[(p.name, tm.name, sd)][key] += st[key]
                        series_player[(p.name, tm.name, sd)]["rating_sum"] += rating
                        series_player[(p.name, tm.name, sd)]["maps"] += 1
                    st = stats[(p.name, "both")]
                    tot = player_totals[(match_type, p.name, tm.name)]
                    for key in ("kills", "deaths", "assists", "fk", "fd", "rounds"):
                        tot[key] += st[key]
                    tot["maps"] += 1
                    mk = multi[p.name]
                    cl = clutch[p.name]
                    t.add(
                        f"{sdir}/matches/kills_stats.csv",
                        [
                            "Tournament",
                            "Stage",
                            "Match Type",
                            "Match Name",
                            "Map",
                            "Team",
                            "Player",
                            "Agents",
                            "2k",
                            "3k",
                            "4k",
                            "5k",
                            "1v1",
                            "1v2",
                            "1v3",
                            "1v4",
                            "1v5",
                            "Econ",
                            "Spike Plants",
                            "Spike Defuses",
                        ],
                        [
                            *mbase,
                            _src_team(tm.name, season),
                            p.name,
                            p.agent.lower(),
                            *[mk.get(f"{i}k") or "" for i in range(2, 6)],
                            *[cl.get(f"1v{i}") or "" for i in range(1, 6)],
                            rng.randint(30, 70),
                            plants[p.name],
                            defuses[p.name],
                        ],
                    )
                    for e in opp.players:
                        for kill_type, src in (("All Kills", pairs), ("First Kills", first_pairs), ("Op Kills", {})):
                            pk, ek = src.get((p.name, e.name), 0), src.get((e.name, p.name), 0)
                            t.add(
                                f"{sdir}/matches/kills.csv",
                                [
                                    "Tournament",
                                    "Stage",
                                    "Match Type",
                                    "Match Name",
                                    "Map",
                                    "Player Team",
                                    "Player",
                                    "Enemy Team",
                                    "Enemy",
                                    "Player Kills",
                                    "Enemy Kills",
                                    "Difference",
                                    "Kill Type",
                                ],
                                [
                                    *mbase,
                                    _src_team(tm.name, season),
                                    p.name,
                                    _src_team(opp.name, season),
                                    e.name,
                                    pk,
                                    ek,
                                    pk - ek,
                                    kill_type,
                                ],
                            )
                for label_key, (initiated, won_n) in sorted(eco_counts.items()):
                    if label_key[0] != slot:
                        continue
                    t.add(
                        f"{sdir}/matches/eco_stats.csv",
                        ["Tournament", "Stage", "Match Type", "Match Name", "Map", "Team", "Type", "Initiated", "Won"],
                        [*mbase, _src_team(tm.name, season), label_key[1], initiated, f"{won_n:.1f}"],
                    )
                counts = method_counts[slot]
                t.add(
                    f"{sdir}/matches/win_loss_methods_count.csv",
                    ["Tournament", "Stage", "Match Type", "Match Name", "Map", "Team", *WIN_LOSS_COUNT_COLUMNS],
                    [*mbase, _src_team(tm.name, season), *[counts.get(c, 0) for c in WIN_LOSS_COUNT_COLUMNS]],
                )
                agents = sorted(p.agent for p in tm.players)
                if legacy:
                    for ag in agents:
                        picked_agents_v1[(match_type, map_name, tm.name, ag)][0 if won else 1] += 1
                else:
                    t.add(
                        f"{sdir}/agents/teams_picked_agents.csv",
                        [
                            "Tournament",
                            "Stage",
                            "Match Type",
                            "Map",
                            "Game ID",
                            "Team",
                            "Opponent",
                            "Result",
                            "Agent 1",
                            "Agent 2",
                            "Agent 3",
                            "Agent 4",
                            "Agent 5",
                        ],
                        [
                            tournament,
                            stage,
                            match_type,
                            map_name,
                            game_id,
                            _src_team(tm.name, season),
                            _src_team(opp.name, season),
                            "win" if won else "loss",
                            *agents,
                        ],
                    )

        # ---- series rollup rows ('All Maps') and the series score
        for (pname, tname, sd), agg in series_player.items():
            r_ = max(agg["rounds"], 1)
            acs = int(agg["kills"] * 150 / r_ + 60)
            agent = next(p.agent for p in roster if p.name == pname).lower()
            t.add(
                f"{sdir}/matches/overview.csv",
                [],
                [
                    *base,
                    "All Maps",
                    pname,
                    _src_team(tname, season),
                    agent,
                    round(agg["rating_sum"] / agg["maps"], 2),
                    acs,
                    int(agg["kills"]),
                    int(agg["deaths"]),
                    int(agg["assists"]),
                    int(agg["kills"] - agg["deaths"]),
                    "70%",
                    int(acs * 0.65),
                    "25%",
                    int(agg["fk"]),
                    int(agg["fd"]),
                    int(agg["fk"] - agg["fd"]),
                    sd,
                ],
            )
        winner = team_a if wins["a"] > wins["b"] else team_b
        score_a, score_b = wins["a"], wins["b"]
        if best_of == 1:  # Bo1 recorded with its round score, as the real 2021-22 data does
            last = t.rows[f"{sdir}/matches/maps_scores.csv"][-1]
            score_a, score_b = last[6], last[11]
        t.add(
            f"{sdir}/matches/scores.csv",
            [
                "Tournament",
                "Stage",
                "Match Type",
                "Match Name",
                "Team A",
                "Team B",
                "Team A Score",
                "Team B Score",
                "Match Result",
            ],
            [
                *base,
                _src_team(team_a.name, season),
                _src_team(team_b.name, season),
                score_a,
                score_b,
                f"{winner.name} won",
            ],
        )
        return winner

    for match_type, a, b, bo in schedule:
        w = play_match(match_type, a, b, bo)
        if match_type == "Semifinals":
            finalists.append(w)
    play_match("Grand Final", finalists[0], finalists[1], 3)

    # ---------------------------------------------------------------- aggregated tables
    for (match_type, map_name, team_name, agent), (won, lost) in sorted(picked_agents_v1.items()):
        t.add(
            f"{sdir}/agents/teams_picked_agents.csv",
            [
                "Tournament",
                "Stage",
                "Match Type",
                "Map",
                "Team",
                "Agent",
                "Total Wins By Map",
                "Total Loss By Map",
                "Total Maps Played",
            ],
            [tournament, stage, match_type, map_name, team_name, agent, won, lost, won + lost],
        )

    agg_level = [] if legacy else ["Aggregation Level"]
    for map_name, (att, dfn, maps) in sorted(map_side_totals.items()):
        total = max(att + dfn, 1)
        t.add(
            f"{sdir}/agents/maps_stats.csv",
            [
                "Tournament",
                "Stage",
                "Match Type",
                "Map",
                "Total Maps Played",
                "Attacker Side Win Percentage",
                "Defender Side Win Percentage",
                *agg_level,
            ],
            [
                tournament,
                "All Stages",
                "All Match Types",
                map_name,
                maps,
                _pct(att / total),
                _pct(dfn / total),
                *([] if legacy else ["Tournament"]),
            ],
        )
        t.add(
            f"{sdir}/agents/agents_pick_rates.csv",
            ["Tournament", "Stage", "Match Type", "Map", "Agent", "Pick Rate", *agg_level],
            [tournament, "All Stages", "All Match Types", map_name, "Jett", "50%", *([] if legacy else ["Tournament"])],
        )

    # vlr-style player aggregates, consistent with the scoreboards (for reconciliation)
    totals_by_scope: dict[tuple, dict] = defaultdict(lambda: defaultdict(float))
    for (match_type, pname, tname), tot in player_totals.items():
        for scope in ((stage, match_type), ("All Stages", "All Match Types")):
            for key, v in tot.items():
                totals_by_scope[(*scope, pname, tname)][key] += v
    for (stg, mt, pname, tname), tot in sorted(totals_by_scope.items()):
        r_ = max(tot["rounds"], 1)
        common = [
            int(tot["rounds"]),
            1.05,
            210,
            round(tot["kills"] / max(tot["deaths"], 1), 2),
            "72%",
            140,
            round(tot["kills"] / r_, 2),
            round(tot["assists"] / r_, 2),
        ]
        tail = [
            round(tot["fk"] / r_, 2),
            round(tot["fd"] / r_, 2),
            "24%",
            "",
            "",
            25,
            int(tot["kills"]),
            int(tot["deaths"]),
            int(tot["assists"]),
            int(tot["fk"]),
            int(tot["fd"]),
        ]
        agent = next(p.agent for p in roster if p.name == pname).lower()
        if legacy:
            t.add(
                f"{sdir}/players_stats/players_stats.csv",
                [
                    "Tournament",
                    "Stage",
                    "Match Type",
                    "Player",
                    "Teams",
                    "Agents",
                    "Rounds Played",
                    "Rating",
                    "Average Combat Score",
                    "Kills:Deaths",
                    "Kill, Assist, Trade, Survive %",
                    "Average Damage Per Round",
                    "Kills Per Round",
                    "Assists Per Round",
                    "First Kills Per Round",
                    "First Deaths Per Round",
                    "Headshot %",
                    "Clutch Success %",
                    "Clutches (won/played)",
                    "Maximum Kills in a Single Map",
                    "Kills",
                    "Deaths",
                    "Assists",
                    "First Kills",
                    "First Deaths",
                ],
                [tournament, stg, mt, pname, tname, agent, *common, *tail],
            )
        else:
            fkfd = round(tot["fk"] / max(tot["fd"], 1), 2)
            t.add(
                f"{sdir}/players_stats/players_stats.csv",
                [
                    "Tournament",
                    "Stage",
                    "Match Type",
                    "Player",
                    "Teams",
                    "Agent",
                    "Map",
                    "Side",
                    "Maps Played",
                    "Agent Pick Rate %",
                    "Rounds Played",
                    "Rating",
                    "Average Combat Score",
                    "Kills:Deaths",
                    "Kill, Assist, Trade, Survive %",
                    "Average Damage Per Round",
                    "Kills Per Round",
                    "Assists Per Round",
                    "First Kills: First Deaths",
                    "First Kills Per Round",
                    "First Deaths Per Round",
                    "Headshot %",
                    "Clutch Success %",
                    "Clutches (won/played)",
                    "Maximum Kills in a Single Map",
                    "Kills",
                    "Deaths",
                    "Assists",
                    "First Kills",
                    "First Deaths",
                ],
                [
                    tournament,
                    stg,
                    mt,
                    pname,
                    _src_team(tname, season),
                    "All Agents",
                    "All Maps",
                    "Both",
                    int(tot["maps"]),
                    "",
                    *common,
                    fkfd,
                    *tail,
                ],
            )


def generate_fixtures(out_dir: Path, seed: int = 7) -> Path:
    """Write synthetic raw data (vct_2022/, vct_2024/, all_ids/) under out_dir."""
    out_dir = Path(out_dir)
    rng = random.Random(seed)
    tables, all_ids = Tables(), Tables()
    next_ids = {"match": 500000, "game": 900000}
    for season, spec in SEASONS.items():
        _write_season(out_dir, season, spec, rng, tables, all_ids, next_ids)
    tables.write(out_dir)
    all_ids.write(out_dir)
    return out_dir
