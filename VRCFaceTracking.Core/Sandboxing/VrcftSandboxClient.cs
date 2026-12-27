using System.Net;
using Microsoft.Extensions.Logging;
using VRCFaceTracking.Core.Sandboxing.IPC;

namespace VRCFaceTracking.Core.Sandboxing;

public delegate void OnPacketReceivedCallback(in IpcPacket packet);

public class VrcftSandboxClient : UdpFullDuplex
{
    private const int HandshakeAttempts = 40;
    private static readonly TimeSpan HandshakeRetryInterval = TimeSpan.FromMilliseconds(250);
    private readonly IPEndPoint _serverEndpoint;
    private readonly ILogger<VrcftSandboxClient> _logger;
    private readonly object _sendLock = new();
    private readonly TaskCompletionSource _initializationRequested = new();

    public OnPacketReceivedCallback OnPacketReceivedCallback;

    public VrcftSandboxClient(int portNumber, ILoggerFactory factory)
        : base(0, null, new IPEndPoint(IPAddress.Loopback, portNumber))
    {
        _logger = factory.CreateLogger<VrcftSandboxClient>();
        _serverEndpoint = new IPEndPoint(IPAddress.Loopback, portNumber);
        Port = ((IPEndPoint)_receivingUdpClient.Client.LocalEndPoint!).Port;
        _logger.LogInformation("Starting sandbox process on port {port}", Port);
    }

    public void Connect(in string modulePath, CancellationToken cancellationToken = default)
    {
        var hello = new HandshakePacket { ModulePath = modulePath };
        for (var attempt = 1; attempt <= HandshakeAttempts; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!_initializationRequested.Task.IsCompleted)
            {
                SendData(hello);
            }

            // An ACK alone does not confirm that the host's capability or init request arrived.
            if (_initializationRequested.Task.Wait(HandshakeRetryInterval, cancellationToken))
            {
                _logger.LogInformation("Received sandbox initialization request after {attempts} handshake attempt(s)", attempt);
                return;
            }
        }

        throw new TimeoutException($"No initialization request received from the VRCFT host on port {_serverEndpoint.Port} after {HandshakeAttempts} handshake attempts.");
    }

    public override void OnBytesReceived(in byte[] data, in IPEndPoint endpoint)
    {
        if (!endpoint.Equals(_serverEndpoint) || !VrcftPacketDecoder.TryDecodePacket(data, out var packet))
        {
            return;
        }

        var packetType = packet.GetPacketType();
        if (packet is HandshakePacket ack)
        {
            if (ack.IsValid && ack.PID == Environment.ProcessId)
            {
                MarkConnected();
                OnPacketReceivedCallback?.Invoke(packet);
            }
            return;
        }

        if (packetType is IpcPacket.PacketType.EventGetSupported or IpcPacket.PacketType.EventInit)
        {
            // The host's request also confirms the connection if the ACK was lost or reordered.
            MarkConnected();
        }
        if (packetType == IpcPacket.PacketType.EventInit)
        {
            _initializationRequested.TrySetResult();
        }

        if (packetType == IpcPacket.PacketType.SplitPacketChunk)
        {
            PartialPacket.DecodePacket(data, out var combinedData);
            if (combinedData.Length > 0)
            {
                OnBytesReceived(combinedData, endpoint);
            }
        }
        else if (packetType != IpcPacket.PacketType.Unknown)
        {
            OnPacketReceivedCallback?.Invoke(packet);
        }
    }

    private void MarkConnected()
    {
        lock (_sendLock)
        {
            if (_isConnected)
            {
                return;
            }

            _isConnected = true;
            SendAllPendingPackets();
        }
        _logger.LogInformation("Sandbox connection confirmed by host on port {port}", _serverEndpoint.Port);
    }

    private void SendData(in byte[] message)
    {
        if (message.Length > MTU)
        {
            foreach (var chunk in PartialPacket.SplitPacketIntoChunks(message, MTU))
            {
                SendData(chunk);
                Thread.Sleep(1);
            }
        }
        else
        {
            _receivingUdpClient.Send(message, message.Length, _serverEndpoint);
        }
    }

    public void SendData(in IpcPacket packet)
    {
        lock (_sendLock)
        {
            if (_isConnected || packet.GetPacketType() == IpcPacket.PacketType.Handshake)
            {
                SendData(packet.GetBytes());
            }
            else
            {
                _eventBus.Push(packet);
            }
        }
    }

    public void SendInitializationReply(byte[] reply)
    {
        lock (_sendLock)
        {
            SendData(reply);
        }
    }

    public void SendAllPendingPackets()
    {
        lock (_sendLock)
        {
            while (_isConnected && _eventBus.Count > 0)
            {
                SendData(_eventBus.Pop<IpcPacket>().GetBytes());
            }
        }
    }
}
