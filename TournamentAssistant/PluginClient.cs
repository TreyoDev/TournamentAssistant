using IPA.Utilities.Async;
using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using TournamentAssistant.Behaviors;
using TournamentAssistant.Interop;
using TournamentAssistant.UnityUtilities;
using TournamentAssistant.Utilities;
using TournamentAssistantShared;
using TournamentAssistantShared.Models;
using TournamentAssistantShared.Models.Packets;
using UnityEngine;
using static TournamentAssistantShared.Models.GameplayModifiers;
using static TournamentAssistantShared.Models.PlayerSpecificSettings;
using Logger = TournamentAssistantShared.Logger;

namespace TournamentAssistant
{
    public class PluginClient(string endpoint, int port) : TAClient(endpoint, port)
    {
        public string SelectedTournament { get; set; }
        public string CurrentMatch { get; set; }

        public event Func<BeatmapLevel, Task> DownloadedSong;
        public event Func<BeatmapKey, GameplayModifiers, PlayerSpecificSettings, OverrideEnvironmentSettings, ColorScheme, bool, bool, bool, bool, int, Task> PlaySong;

        // ---- Keeping a player in the tournament when the connection is lost ----

        // Raised after a lost connection was brought back and the tournament joined again. Our user has a new
        // id by then and the server has taken the old one out of its match
        public event Func<Task> Rejoined;

        // Makes a fresh sign-in token (they expire), set by whoever created the client
        public Func<string> TokenSource { get; set; }

        // True while the tournament room is open (as opposed to the tournament list or a qualifier)
        public bool InRoom { get; set; }

        // Who we were and which match we were in when the coordinator started the song. The result and the live
        // scores go out under these: a reconnect mid-song gives us a new id the coordinator has never seen
        public User SongPlayer { get; set; }
        public string SongMatch { get; set; }

        public bool Reconnecting => _reconnecting == 1;

        private int _reconnecting;
        private Push.SongFinished _lastResult;
        private DateTime _lastResultSentAt;

        // ---- Talking to a coordinator that knows this build ----
        //
        // Such a coordinator sends short text commands inside a prompt request titled ControlTitle. They are
        // answered here and never shown. It only sends them to games whose mod list names this build, so the
        // stock plugin never sees one; a stock coordinator never sends any, and nothing below changes then.
        //
        //   hello               -> our build. From then on results in this tournament are confirmed
        //   ack <level> <score> -> ok. That result has arrived and is not sent again
        //   ready? <level>      -> ready, or wait:<why>. Whether a song started now would start at once
        public const string ControlTitle = "msu:ctl";

        // The tournament in which a coordinator said it confirms results
        private string _confirmingTournament;
        private Push.SongFinished _confirmedResult;

        // The map the coordinator last had us load
        public string LoadedLevelId { get; private set; }

        private const int ResendUnconfirmedEverySeconds = 3;
        private const int MaxResultSends = 20;

        private const int ReconnectForSeconds = 180;
        private const int DeliverResultForSeconds = 180;

        protected override async Task Client_ServerDisconnected()
        {
            // Not in a tournament, or closed on purpose: nothing to hold on to
            if (ShutdownRequested || string.IsNullOrEmpty(SelectedTournament))
            {
                await base.Client_ServerDisconnected();
                return;
            }

            if (Interlocked.Exchange(ref _reconnecting, 1) == 1) return;

            var back = false;
            try
            {
                Logger.Warning("Lost the connection to the server, reconnecting...");
                SuppressConnectEvents = true;

                var previous = StateManager.GetUser(SelectedTournament, StateManager.GetSelfGuid());
                var giveUpAt = DateTime.UtcNow.AddSeconds(ReconnectForSeconds);

                for (var attempt = 1; DateTime.UtcNow < giveUpAt && !ShutdownRequested; attempt++)
                {
                    try
                    {
                        var token = TokenSource?.Invoke();
                        if (!string.IsNullOrEmpty(token)) SetAuthToken(token);

                        var connect = await Connect();
                        if (ShutdownRequested) break;

                        if (connect.Type == Response.ResponseType.Success)
                        {
                            var join = await JoinTournament(SelectedTournament);
                            if (join.Type == Response.ResponseType.Success)
                            {
                                back = true;
                                break;
                            }

                            Logger.Warning($"Reconnected, but could not join the tournament again: {join.join?.Message}");
                            client?.Shutdown();
                            break; // the tournament is gone or we may not join it: trying again changes nothing
                        }
                        else if (connect.connect?.Reason == Response.Connect.ConnectFailReason.IncorrectVersion)
                        {
                            client?.Shutdown();
                            break;
                        }
                    }
                    catch (Exception e)
                    {
                        Logger.Debug($"Reconnect attempt {attempt} failed: {e.Message}");
                    }

                    await Task.Delay(Math.Min(attempt * 1000, 5000));
                }

                if (back && !ShutdownRequested)
                {
                    Logger.Success("Reconnected and back in the tournament");

                    // Say where we are again: the server knows us as a new user
                    try
                    {
                        var me = StateManager.GetUser(SelectedTournament, StateManager.GetSelfGuid());
                        if (me != null)
                        {
                            if (previous != null) me.TeamId = previous.TeamId;
                            me.PlayState = !Plugin.IsInMenu() ? User.PlayStates.InGame
                                : InRoom ? User.PlayStates.WaitingForCoordinator
                                : User.PlayStates.InMenu;
                            await UpdateUser(SelectedTournament, me);
                        }
                    }
                    catch (Exception e)
                    {
                        Logger.Error($"Could not report our state after reconnecting: {e.Message}");
                    }

                    // A result written to a connection that died right after may never have arrived
                    var last = _lastResult;
                    // (with a coordinator that confirms results the sender below is still at it and sees to this)
                    if (last != null && !ResultsAreConfirmed(last) && (DateTime.UtcNow - _lastResultSentAt).TotalSeconds < 20)
                    {
                        Logger.Warning("Sending the last song result again after the reconnect");
                        QueueSongFinished(last);
                    }
                }
            }
            finally
            {
                SuppressConnectEvents = false;
                Interlocked.Exchange(ref _reconnecting, 0);
            }

            if (back)
            {
                try
                {
                    if (Rejoined != null) await Rejoined.Invoke();
                }
                catch (Exception e)
                {
                    Logger.Error($"Rejoined handler failed: {e}");
                }
            }
            else if (!ShutdownRequested)
            {
                Logger.Error("Could not get the connection back");
                await RaiseServerDisconnected();
            }
        }

        // Sends a song result and keeps trying until it has been written to a live connection.
        // The result is what the whole match is for: it must not depend on the connection being up at the
        // very moment the song ends
        //
        // Where a coordinator confirms results (see ControlTitle) "written" is not taken for "arrived": the
        // result is sent again every few seconds until the coordinator says it has it
        public void QueueSongFinished(Push.SongFinished result)
        {
            _lastResult = result;
            Task.Run(async () =>
            {
                var giveUpAt = DateTime.UtcNow.AddSeconds(DeliverResultForSeconds);
                var sends = 0;
                var nextSendAt = DateTime.MinValue;

                // (a newer result takes over: one song's result is not chased into the next song)
                while (DateTime.UtcNow < giveUpAt && !ShutdownRequested && ReferenceEquals(_lastResult, result))
                {
                    if (ReferenceEquals(_confirmedResult, result))
                    {
                        Logger.Debug($"RESULT CONFIRMED: {result.Score}");
                        return;
                    }

                    if (Connected && !Reconnecting && DateTime.UtcNow >= nextSendAt)
                    {
                        try
                        {
                            await SendSongFinished(result);
                            sends++;
                            _lastResultSentAt = DateTime.UtcNow;
                            nextSendAt = DateTime.UtcNow.AddSeconds(ResendUnconfirmedEverySeconds);
                            Logger.Debug($"RESULT SENT: {result.Score}{(sends > 1 ? $" (send {sends})" : "")}");

                            // Nobody here confirms results: written to a live connection is all there is to know
                            if (!ResultsAreConfirmed(result)) return;
                            if (sends >= MaxResultSends) break;
                        }
                        catch (Exception e)
                        {
                            Logger.Warning($"Could not send the song result, trying again: {e.Message}");
                        }
                    }

                    await Task.Delay(250);
                }

                if (ReferenceEquals(_lastResult, result) && !ReferenceEquals(_confirmedResult, result))
                {
                    Logger.Error(sends > 0
                        ? $"The song result ({result.Score}) was sent {sends} times and never confirmed"
                        : $"The song result ({result.Score}) was never delivered");
                }
            });
        }

        private bool ResultsAreConfirmed(Push.SongFinished result)
        {
            return !string.IsNullOrEmpty(_confirmingTournament) && _confirmingTournament == result.TournamentId;
        }

        private async Task HandleControl(string packetId, string from, string text)
        {
            var parts = (text ?? "").Split(new[] { ' ' }, StringSplitOptions.RemoveEmptyEntries);
            var answer = "?";
            try
            {
                switch (parts.Length > 0 ? parts[0] : "")
                {
                    case "hello":
                        _confirmingTournament = SelectedTournament;
                        answer = Plugin.MsuBuild;
                        break;
                    case "ack":
                        var pending = _lastResult;
                        if (pending != null && parts.Length >= 3
                            && string.Equals(pending.Beatmap?.LevelId, parts[1], StringComparison.OrdinalIgnoreCase)
                            && pending.Score.ToString() == parts[2])
                        {
                            _confirmedResult = pending;
                            answer = "ok";
                        }
                        else answer = "unknown";
                        break;
                    case "ready?":
                        answer = await ReadyFor(parts.Length >= 2 ? parts[1] : "");
                        break;
                }
            }
            catch (Exception e)
            {
                Logger.Error($"Control message '{text}' failed: {e.Message}");
                answer = "error";
            }

            await SendPromptResopnse(packetId, from, answer);
        }

        // Whether a song started this instant would start at once: the room is open, nothing else is on
        // screen in place of the menu, and the map is in the level list
        private Task<string> ReadyFor(string levelId)
        {
            return UnityMainThreadTaskScheduler.Factory.StartNew(() =>
            {
                if (!Plugin.IsInMenu()) return "wait:still in a song";
                if (!InRoom) return "wait:the tournament room is not open";
                if (Reconnecting) return "wait:reconnecting";
                if (string.IsNullOrEmpty(levelId)) return "ready";
                if (SongUtils.GetLevelById(levelId) == null) return "wait:the map is not in the song list";
                if (!string.Equals(LoadedLevelId, levelId, StringComparison.OrdinalIgnoreCase)) return "wait:the map has not finished loading";
                return "ready";
            });
        }

        protected override async Task Client_PacketReceived(Packet packet)
        {
            // A coordinator's control message: answered here, never shown as a prompt
            if (packet.packetCase == Packet.packetOneofCase.Request
                && packet.Request.TypeCase == Request.TypeOneofCase.show_prompt
                && packet.Request.show_prompt.MessageTitle == ControlTitle)
            {
                await HandleControl(packet.Id, packet.From, packet.Request.show_prompt.MessageText);
                return;
            }

            await base.Client_PacketReceived(packet);

            if (packet.packetCase == Packet.packetOneofCase.Command)
            {
                var command = packet.Command;
                if (command.ReturnToMenu)
                {
                    // If we return to menu mid stream-sync, clear the screen overlay
                    ScreenOverlay.Instance?.Clear();
                    if (!Plugin.IsInMenu()) PlayerUtils.ReturnToMenu();
                }
                else if (command.StreamSyncShowImage)
                {
                    var showImage = command.StreamSyncShowImage;
                    if (showImage)
                    {
                        ScreenOverlay.Instance?.ShowPng();
                    }
                    else
                    {
                        ScreenOverlay.Instance?.Clear();
                    }
                }
                else if (command.DelayTestFinish)
                {
                    await UnityMainThreadTaskScheduler.Factory.StartNew(() =>
                    {
                        ScreenOverlay.Instance?.Clear();
                        if (SyncHandler.Instance != null)
                        {
                            SyncHandler.Instance.Resume();
                            SyncHandler.Destroy();
                        }
                    });
                }
                else if (command.TypeCase == Command.TypeOneofCase.play_song)
                {
                    var playSong = command.play_song;
                    var levelId = playSong.GameplayParameters.Beatmap.LevelId.ToUpper();
                    var characteristicName = playSong.GameplayParameters.Beatmap.Characteristic?.SerializedName;
                    var desiredDifficulty = (BeatmapDifficulty)playSong.GameplayParameters.Beatmap.Difficulty;

                    // Look everything up on the main thread, since the level list is rebuilt there when songs refresh.
                    // If the map, characteristic or difficulty isn't there, don't throw (which used to silently leave the
                    // player sitting in the menu while everyone else played), and don't play something else instead
                    BeatmapLevel desiredLevel = null;
                    BeatmapKey? desiredKey = null;
                    var playerData = await UnityMainThreadTaskScheduler.Factory.StartNew(() =>
                    {
                        desiredLevel = SongUtils.GetLevelById(levelId);
                        if (desiredLevel != null)
                        {
                            desiredKey = desiredLevel.GetBeatmapKeys()
                                .Cast<BeatmapKey?>()
                                .FirstOrDefault(x =>
                                    (string.IsNullOrEmpty(characteristicName) || x.Value.beatmapCharacteristic.serializedName == characteristicName) &&
                                    x.Value.difficulty == desiredDifficulty);

                            if (desiredKey != null && desiredKey.Value.levelId.StartsWith("custom_level_") && !SongUtils.HasRequirements(desiredKey.Value))
                            {
                                desiredKey = null;
                            }
                        }

                        return Resources.FindObjectsOfTypeAll<PlayerDataModel>().First().playerData;
                    });

                    if (desiredLevel == null || desiredKey == null)
                    {
                        Logger.Error($"Can't play {levelId} ({characteristicName} {desiredDifficulty}): {(desiredLevel == null ? "the map isn't loaded" : "it doesn't have that characteristic/difficulty")}");
                        return;
                    }

                    var key = desiredKey.Value;

                    var playerSettings = playerData.playerSpecificSettings;

                    // We have to recreate all this to be sure autorestart is disabled, even if the coordinator hasn't specified any player settings
                    playerSettings = new PlayerSpecificSettings(
                        playerSettings.leftHanded,
                        playerSettings.playerHeight,
                        playerSettings.automaticPlayerHeight,
                        playerSettings.sfxVolume,
                        playerSettings.reduceDebris,
                        playerSettings.noTextsAndHuds,
                        playerSettings.noFailEffects,
                        playerSettings.advancedHud,
                        false, // playerSettings.autoRestart,
                        playerSettings.saberTrailIntensity,
                        playerSettings.noteJumpDurationTypeSettings,
                        playerSettings.noteJumpFixedDuration,
                        playerSettings.noteJumpStartBeatOffset,
                        playerSettings.hideNoteSpawnEffect,
                        playerSettings.adaptiveSfx,
                        playerSettings.arcsHapticFeedback,
                        playerSettings.arcVisibility,
                        playerSettings.environmentEffectsFilterDefaultPreset,
                        playerSettings.environmentEffectsFilterExpertPlusPreset,
                        playerSettings.headsetHapticIntensity
                        );

                    // Override defaults if we have forced options enabled
                    if (playSong.GameplayParameters.PlayerSettings.Options != PlayerOptions.NoPlayerOptions)
                    {
                        playerSettings = new PlayerSpecificSettings(
                            playSong.GameplayParameters.PlayerSettings.Options.HasFlag(PlayerOptions.LeftHanded),
                            playSong.GameplayParameters.PlayerSettings.PlayerHeight,
                            playSong.GameplayParameters.PlayerSettings.Options.HasFlag(PlayerOptions.AutoPlayerHeight),
                            playSong.GameplayParameters.PlayerSettings.SfxVolume,
                            playSong.GameplayParameters.PlayerSettings.Options.HasFlag(PlayerOptions.ReduceDebris),
                            playSong.GameplayParameters.PlayerSettings.Options.HasFlag(PlayerOptions.NoHud),
                            playSong.GameplayParameters.PlayerSettings.Options.HasFlag(PlayerOptions.NoFailEffects),
                            playSong.GameplayParameters.PlayerSettings.Options.HasFlag(PlayerOptions.AdvancedHud),
                            playSong.GameplayParameters.PlayerSettings.Options.HasFlag(PlayerOptions.AutoRestart),
                            playSong.GameplayParameters.PlayerSettings.SaberTrailIntensity,
                            (NoteJumpDurationTypeSettings)playSong.GameplayParameters.PlayerSettings.note_jump_duration_type_settings,
                            playSong.GameplayParameters.PlayerSettings.NoteJumpFixedDuration,
                            playSong.GameplayParameters.PlayerSettings.NoteJumpStartBeatOffset,
                            playSong.GameplayParameters.PlayerSettings.Options.HasFlag(PlayerOptions.HideNoteSpawnEffect),
                            playSong.GameplayParameters.PlayerSettings.Options.HasFlag(PlayerOptions.AdaptiveSfx),
                            playSong.GameplayParameters.PlayerSettings.Options.HasFlag(PlayerOptions.ArcsHapticFeedback),
                            (ArcVisibilityType)playSong.GameplayParameters.PlayerSettings.arc_visibility_type,
                            playSong.GameplayParameters.PlayerSettings.Options.HasFlag(PlayerOptions.StaticLights)
                                ? EnvironmentEffectsFilterPreset.NoEffects
                                : EnvironmentEffectsFilterPreset.AllEffects,
                            playSong.GameplayParameters.PlayerSettings.Options.HasFlag(PlayerOptions.StaticLights)
                                ? EnvironmentEffectsFilterPreset.NoEffects
                                : EnvironmentEffectsFilterPreset.AllEffects,
                            0.7f
                        );
                    }

                    var songSpeed = GameplayModifiers.SongSpeed.Normal;
                    if (playSong.GameplayParameters.GameplayModifiers.Options.HasFlag(GameOptions.SlowSong))
                        songSpeed = GameplayModifiers.SongSpeed.Slower;
                    if (playSong.GameplayParameters.GameplayModifiers.Options.HasFlag(GameOptions.FastSong))
                        songSpeed = GameplayModifiers.SongSpeed.Faster;
                    if (playSong.GameplayParameters.GameplayModifiers.Options.HasFlag(GameOptions.SuperFastSong))
                        songSpeed = GameplayModifiers.SongSpeed.SuperFast;

                    var gameplayModifiers = new GameplayModifiers(
                        playSong.GameplayParameters.GameplayModifiers.Options.HasFlag(GameOptions.BatteryEnergy)
                            ? GameplayModifiers.EnergyType.Battery
                            : GameplayModifiers.EnergyType.Bar,
                        playSong.GameplayParameters.GameplayModifiers.Options.HasFlag(GameOptions.NoFail) && !Plugin.DisableFail,
                        playSong.GameplayParameters.GameplayModifiers.Options.HasFlag(GameOptions.InstaFail),
                        playSong.GameplayParameters.GameplayModifiers.Options.HasFlag(GameOptions.FailOnClash),
                        playSong.GameplayParameters.GameplayModifiers.Options.HasFlag(GameOptions.NoObstacles)
                            ? GameplayModifiers.EnabledObstacleType.NoObstacles
                            : GameplayModifiers.EnabledObstacleType.All,
                        playSong.GameplayParameters.GameplayModifiers.Options.HasFlag(GameOptions.NoBombs),
                        playSong.GameplayParameters.GameplayModifiers.Options.HasFlag(GameOptions.FastNotes),
                        playSong.GameplayParameters.GameplayModifiers.Options.HasFlag(GameOptions.StrictAngles),
                        playSong.GameplayParameters.GameplayModifiers.Options.HasFlag(GameOptions.DisappearingArrows),
                        songSpeed,
                        playSong.GameplayParameters.GameplayModifiers.Options.HasFlag(GameOptions.NoArrows),
                        playSong.GameplayParameters.GameplayModifiers.Options.HasFlag(GameOptions.GhostNotes),
                        playSong.GameplayParameters.GameplayModifiers.Options.HasFlag(GameOptions.ProMode) || playerData.gameplayModifiers.proMode, // Allow players to override promode setting,
                        playSong.GameplayParameters.GameplayModifiers.Options.HasFlag(GameOptions.ZenMode),
                        playSong.GameplayParameters.GameplayModifiers.Options.HasFlag(GameOptions.SmallCubes)
                    );

                    var colorScheme = playerData.colorSchemesSettings.overrideDefaultColors
                        ? playerData.colorSchemesSettings.GetSelectedColorScheme()
                        : null;

                    // Disable score submission if nofail is on. This is specifically for Hidden Sabers, though it may stay longer
                    if (playSong.GameplayParameters.DisableScoresaberSubmission)
                    {
                        BS_Utils.Gameplay.ScoreSubmission.DisableSubmission(Constants.NAME);
                    }

                    if (playSong.GameplayParameters.DisableCustomNotesOnStream)
                    {
                        EnableHMDOnly();
                    }

                    PlaySong?.Invoke(key, gameplayModifiers,
                        playerSettings, playerData.overrideEnvironmentSettings, colorScheme, playSong.GameplayParameters.ShowScoreboard,
                        playSong.GameplayParameters.UseSync, playSong.GameplayParameters.DisableFail, playSong.GameplayParameters.DisablePause, playSong.GameplayParameters.CountdownMs);
                }
                else if (command.TypeCase == Command.TypeOneofCase.modify_gameplay)
                {
                    var modifyGameplay = command.modify_gameplay;

                    BS_Utils.Gameplay.ScoreSubmission.DisableSubmission(Constants.NAME);

                    if (modifyGameplay.modifier == Command.ModifyGameplay.Modifier.InvertColors)
                    {
                        MidPlayModifiers.InvertColors = !MidPlayModifiers.InvertColors;
                    }
                    else if (modifyGameplay.modifier == Command.ModifyGameplay.Modifier.InvertHandedness)
                    {
                        MidPlayModifiers.InvertHands = !MidPlayModifiers.InvertHands;
                    }
                    else if (modifyGameplay.modifier == Command.ModifyGameplay.Modifier.DisableBlueNotes)
                    {
                        MidPlayModifiers.DisableBlueNotes = !MidPlayModifiers.DisableBlueNotes;
                    }
                    else if (modifyGameplay.modifier == Command.ModifyGameplay.Modifier.DisableRedNotes)
                    {
                        MidPlayModifiers.DisableRedNotes = !MidPlayModifiers.DisableRedNotes;
                    }
                }
                else if (command.TypeCase == Command.TypeOneofCase.show_color_for_stream_sync)
                {
                    var showColorForStreamSync = command.show_color_for_stream_sync;
                    ScreenOverlay.Instance?.ShowColor(showColorForStreamSync.Color);
                }
            }
            else if (packet.packetCase == Packet.packetOneofCase.Request)
            {
                var request = packet.Request;
                if (request.TypeCase == Request.TypeOneofCase.load_song)
                {
                    var loadSong = request.load_song;

                    if (!Plugin.IsInMenu())
                    {
                        await SendResponse([packet.From], new Response
                        {
                            Type = Response.ResponseType.Fail,
                            RespondingToPacketId = packet.Id,
                            load_song = new Response.LoadSong
                            {
                                LevelId = loadSong.LevelId,
                                Message = "You cannot have a player download a map while they're playing"
                            }
                        });
                        return;
                    }

                    LoadedLevelId = null;

                    Action<BeatmapLevel> songDownloaded = (loadedLevel) =>
                    {
                        LoadedLevelId = loadedLevel.levelID;

                        Task.Run(async () =>
                        {
                            // Send updated download status
                            await UpdateDownloadState(User.DownloadStates.Downloaded);

                            var level = new Beatmap
                            {
                                LevelId = loadedLevel.levelID,
                                Name = loadedLevel.songName,
                            };

                            // Not sure this is used anywhere... Shame. It's always been a pain to deal with
                            /*level.Characteristics.AddRange(loadedLevel.previewDifficultyBeatmapSets.Select(x => new Characteristic
                            {
                                SerializedName = x.beatmapCharacteristic.serializedName,
                                Difficulties = x.beatmapDifficulties.Select(x => (int)x).ToArray()
                            }));*/

                            await SendResponse([packet.From], new Response
                            {
                                Type = Response.ResponseType.Success,
                                RespondingToPacketId = packet.Id,
                                load_song = new Response.LoadSong
                                {
                                    LevelId = loadedLevel.levelID
                                }
                            });
                        });

                        // Notify any listeners of the client that a song has been loaded
                        DownloadedSong?.Invoke(loadedLevel);
                    };

                    async Task loadSongFailed()
                    {
                        await UpdateDownloadState(User.DownloadStates.DownloadError);

                        await SendResponse([packet.From], new Response
                        {
                            Type = Response.ResponseType.Fail,
                            RespondingToPacketId = packet.Id,
                            load_song = new Response.LoadSong
                            {
                                LevelId = loadSong.LevelId
                            }
                        });
                    }

                    // The refreshed level list can still be missing the requested song, so report that as a
                    // failure instead of leaving the coordinator waiting for a response
                    async Task loadLevel()
                    {
                        var level = SongUtils.GetLevelById(loadSong.LevelId);
                        if (level != null)
                        {
                            songDownloaded(level);
                        }
                        else
                        {
                            await loadSongFailed();
                        }
                    }

                    if (SongUtils.GetLevelById(loadSong.LevelId) != null)
                    {
                        await loadLevel();
                    }
                    else
                    {
                        async void loadSongAction(string hash, bool succeeded)
                        {
                            try
                            {
                                if (succeeded)
                                {
                                    await loadLevel();
                                }
                                else
                                {
                                    await loadSongFailed();
                                }
                            }
                            catch (Exception e)
                            {
                                Logger.Error($"Error while loading downloaded song: {e}");
                            }
                        }

                        await UpdateDownloadState(User.DownloadStates.Downloading);

                        SongDownloader.DownloadSong(
                            loadSong.LevelId,
                            songDownloaded: loadSongAction,
                            downloadProgressChanged: (hash, progress) => Logger.Debug($"DOWNLOAD PROGRESS ({hash}): {progress}"),
                            customHostUrl: loadSong.CustomHostUrl);
                    }
                }
                else if (request.TypeCase == Request.TypeOneofCase.preload_image_for_stream_sync)
                {
                    var file = request.preload_image_for_stream_sync;

                    var pngBytes = file.Compressed ? CompressionUtils.Decompress(file.Data.ToArray()) : file.Data.ToArray();
                    ScreenOverlay.Instance.SetPngBytes(pngBytes);

                    await SendResponse([packet.From], new Response
                    {
                        Type = Response.ResponseType.Success,
                        RespondingToPacketId = packet.Id,
                        preload_image_for_stream_sync = new Response.PreloadImageForStreamSync
                        {
                            FileId = file.FileId
                        }
                    });
                }
            }
        }

        private async Task UpdateDownloadState(User.DownloadStates downloadState)
        {
            // We may have been removed from the tournament while the song was downloading
            var user = StateManager.GetUser(SelectedTournament, StateManager.GetSelfGuid());
            if (user == null)
            {
                return;
            }

            user.DownloadState = downloadState;
            await UpdateUser(SelectedTournament, user);
        }

        // Broken off so that if custom notes isn't installed, we don't try to load anything from it
        private static void EnableHMDOnly()
        {
            CustomNotesInterop.EnableHMDOnly();
        }
    }
}
