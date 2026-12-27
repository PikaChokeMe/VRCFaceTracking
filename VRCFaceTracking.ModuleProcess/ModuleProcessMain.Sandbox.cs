using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using VRCFaceTracking.Core.Library;
using VRCFaceTracking.Core.Sandboxing;
using VRCFaceTracking.Core.Sandboxing.IPC;

namespace VRCFaceTracking.ModuleProcess;

// Got sick of the sandbox IPC handling stuff being in main
public partial class ModuleProcessMain
{
    private const double CONNECTION_TIMEOUT = 60.0;

    public static VrcftSandboxClient Client;

    private static readonly ConcurrentQueue<IpcPacket> _packetsToSend = new();
    private static Timer? _connectionTimer;
    private static readonly TaskCompletionSource<byte[]> _initializationReply = new();
    private static readonly TaskCompletionSource _initializationConfirmed = new();

    private static void ConnectSandboxClient(int serverPortNumber, string modulePath)
    {
        Client = new VrcftSandboxClient(serverPortNumber, LoggerFactory);

        // Forward log messages from this process back to the VRCFT host.
        ProxyLogger.OnLog += (level, msg) => Client.SendData(new EventLogPacket(level, msg));

        _connectionTimer = new Timer(_ =>
        {
            Logger.LogWarning("No packets received for {timeout}s, assuming connection lost", CONNECTION_TIMEOUT);
            System.Diagnostics.Process.GetCurrentProcess().Kill();
        }, null, TimeSpan.FromSeconds(CONNECTION_TIMEOUT), Timeout.InfiniteTimeSpan);

        Client.OnPacketReceivedCallback += OnClientPacketReceived;
        Logger.LogInformation("Connecting to Sandbox Server");
        Client.Connect(modulePath, cts.Token);

        // Start the retry window only after the plugin has finished initializing.
        var reply = _initializationReply.Task.WaitAsync(cts.Token).GetAwaiter().GetResult();
        const int maxAttempts = 4;
        for (var attempt = 1; attempt <= maxAttempts; attempt++)
        {
            if (attempt > 1)
            {
                Logger.LogInformation("Retrying module initialization reply (attempt {attempt})", attempt);
            }
            Client.SendInitializationReply(reply);
            if (_initializationConfirmed.Task.Wait(TimeSpan.FromMilliseconds(250), cts.Token))
            {
                return;
            }
        }
        Logger.LogWarning("No host confirmation after {attempts} initialization replies", maxAttempts);
    }

    private static void OnClientPacketReceived(in IpcPacket packet)
    {
        // Any packet resets the "connection lost" timer.
        _connectionTimer?.Change(TimeSpan.FromSeconds(CONNECTION_TIMEOUT), Timeout.InfiniteTimeSpan);

        switch (packet.GetPacketType())
        {
            case IpcPacket.PacketType.EventGetSupported:
                HandleGetSupported();
                break;

            case IpcPacket.PacketType.EventInit:
                HandleInit((EventInitPacket)packet);
                break;

            case IpcPacket.PacketType.EventTeardown:
                HandleTeardown();
                break;

            case IpcPacket.PacketType.EventUpdate:
                if (!_initializationConfirmed.Task.IsCompleted) _initializationConfirmed.TrySetResult();
                _packetsToSend.Enqueue(new ReplyUpdatePacket());
                break;

            case IpcPacket.PacketType.EventUpdateStatus:
                _initializationConfirmed.TrySetResult();
                var updateStatus = (EventStatusUpdatePacket)packet;
                DefModuleAssembly.TrackingModule.Status = updateStatus.ModuleState;
                DefModuleAssembly.TrackingModule.ModuleInformation.UsingEye = updateStatus.UsingEye;
                DefModuleAssembly.TrackingModule.ModuleInformation.UsingExpression = updateStatus.UsingExpression;
                break;
        }
    }

    private static void HandleGetSupported()
    {
        var result = DefModuleAssembly.TrackingModule.Supported;
        Client.SendData(new ReplySupportedPacket
        {
            eyeAvailable        = result.SupportsEye,
            expressionAvailable = result.SupportsExpression,
        });
    }

    private static void HandleInit(EventInitPacket pkt)
    {
        if (_initializationReply.Task.IsCompletedSuccessfully)
        {
            Client.SendInitializationReply(_initializationReply.Task.Result);
            return;
        }

        bool eyeSuccess = false, expressionSuccess = false;
        try
        {
            (eyeSuccess, expressionSuccess) = DefModuleAssembly.TrackingModule.Initialize(pkt.eyeAvailable, pkt.expressionAvailable);
        }
        catch (MissingMethodException)
        {
            Logger.LogError("{moduleName} does not properly implement ExtTrackingModule. Skipping.", DefModuleAssembly.GetType().Name);
        }
        catch (Exception e)
        {
            Logger.LogError("Exception initializing {module}. Skipping. {e}", DefModuleAssembly.GetType().Name, e);
        }

        if (eyeSuccess || expressionSuccess)
        {
            DefModuleAssembly._updateCts = new CancellationTokenSource();
            var thread = new Thread(() =>
            {
                while (!DefModuleAssembly._updateCts.IsCancellationRequested)
                {
                    DefModuleAssembly.TrackingModule.Update();
                }
            })
            {
                // Let the worker exit if a module blocks in native code.
                IsBackground = true,
            };
            thread.Start();
        }

        // Encode once so retries reuse the same icon bytes after their streams have been read.
        var metadata = DefModuleAssembly.TrackingModule?.ModuleInformation ?? default;
        _initializationReply.SetResult(new ReplyInitPacket
        {
            eyeSuccess            = eyeSuccess,
            expressionSuccess     = expressionSuccess,
            ModuleInformationName = metadata.Name ?? Path.GetFileNameWithoutExtension(DefModuleAssembly.ModulePath),
            IconDataStreams       = eyeSuccess || expressionSuccess ? metadata.StaticImages : [],
        }.GetBytes());
    }

    private static void HandleTeardown()
    {
        Logger.LogInformation("Received Teardown packet");
        DefModuleAssembly._updateCts?.Cancel();
        try
        {
            DefModuleAssembly.TrackingModule.Teardown();
        }
        catch (Exception e)
        {
            Logger.LogWarning("Tracking module failed to cleanly shut down.");
            Logger.LogError(e.ToString());
        }

        Logger.LogInformation("Cancelled Update Threads");

        // Ack teardown so VRCFT doesn't force-kill us, then flush.
        Client.SendData(new ReplyTeardownPacket());
        Client.SendAllPendingPackets();

        Logger.LogInformation("Sent teardown ACK");
        Environment.Exit(ModuleProcessExitCodes.OK);
    }

    private static void RunSandboxPumpLoop()
    {
        while (WaitForPackets && !cts.IsCancellationRequested)
        {
            while (_packetsToSend.TryDequeue(out var pkt))
            {
                if (pkt == null) continue;
                Client.SendData(pkt);
            }

            Thread.Sleep(1);
        }

        _connectionTimer?.Dispose();
    }
}
