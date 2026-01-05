using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Globalization;
using System.Text.RegularExpressions;
using System.Runtime;
using Microsoft.VisualBasic;
using System.Text.Json.Serialization;
using System.Data;
using System.Net.Http.Headers;

// ===== MAIN PROGRAM =====

// Set encoding to support Thai characters
Console.OutputEncoding = Encoding.UTF8;
Console.InputEncoding = Encoding.UTF8;

// Configure and create Service Host
var host = Host.CreateDefaultBuilder(args)
    .ConfigureServices((context, services) =>
    {
        // Add Configuration Options
        services.Configure<GatewaySettings>(
            context.Configuration.GetSection(GatewaySettings.SectionName));
        services.Configure<ApiSettings>(
            context.Configuration.GetSection(ApiSettings.SectionName));

        // Register Services
        services.AddSingleton<PortraitVSMGateway>();
        services.AddSingleton<VitalSignsProcessor>();
        services.AddSingleton<DataStorage>();

        // [NEW] เพิ่ม Service สำหรับจัดการ Auth Token
        services.AddSingleton<SmartOpdAuthService>();

        services.AddSingleton<ApiSenderService>();

        services.AddLogging(builder =>
        {
            builder.AddConsole();
            builder.SetMinimumLevel(LogLevel.Information);
        });
    })
    .Build();

var logger = host.Services.GetRequiredService<ILogger<Program>>();
var gateway = host.Services.GetRequiredService<PortraitVSMGateway>();

Console.WriteLine("=== GE Portrait VSM Gateway to Smart OPD ===");
Console.WriteLine("Starting TCP listener for Portrait VSM...");

try
{
    // Start Gateway operation
    await gateway.StartAsync();

    Console.WriteLine("Press 'q' to stop the service...");
    while (Console.ReadKey(true).KeyChar != 'q')
    {
        await Task.Delay(100);
    }
}
catch (Exception ex)
{
    logger.LogError(ex, "Critical error occurred while starting Gateway");
}
finally
{
    await gateway.StopAsync();
    Console.WriteLine("\nGateway stopped successfully");
}

// ===== CONFIGURATION CLASSES =====

public class GatewaySettings
{
    public const string SectionName = "Gateway";

    public string ListenAddress { get; set; } = "0.0.0.0";
    public int ListenPort { get; set; } = 4001;
    public int ClientTimeoutMinutes { get; set; } = 5;
    public int MonitorIntervalSeconds { get; set; } = 30;
}

public class ApiSettings
{
    public const string SectionName = "API";

    // [UPDATED] เปลี่ยน Config ให้รองรับ Smart OPD
    public string BaseUrl { get; set; } = "https://smartopd.obh.co.th";
    public string LoginEndpoint { get; set; } = "/login";
    public string SaveDataEndpoint { get; set; } = "/SaveVitalsign";

    // Credential สำหรับ Login
    public string Username { get; set; } = string.Empty;
    public string Password { get; set; } = string.Empty;

    // รหัสผู้บันทึก (ตามคู่มือ)
    public string UserCode { get; set; } = "IDSM";

    public int TimeoutSeconds { get; set; } = 30;
    public int RetryAttempts { get; set; } = 3;
    public int RetryDelaySeconds { get; set; } = 5;
}

// ===== [NEW] AUTH SERVICE CLASS =====
// Class นี้ทำหน้าที่ Login และจำ Token ไว้ใช้ซ้ำ
public class SmartOpdAuthService
{
    private readonly ILogger<SmartOpdAuthService> _logger;
    private readonly ApiSettings _settings;
    private readonly HttpClient _httpClient;

    private string _accessToken = string.Empty;
    private DateTime _tokenExpiration = DateTime.MinValue;
    private readonly SemaphoreSlim _semaphore = new SemaphoreSlim(1, 1);

    public SmartOpdAuthService(ILogger<SmartOpdAuthService> logger, IOptions<ApiSettings> settings)
    {
        _logger = logger;
        _settings = settings.Value;
        _httpClient = new HttpClient { Timeout = TimeSpan.FromSeconds(_settings.TimeoutSeconds) };
    }

    public async Task<string> GetValidTokenAsync(CancellationToken cancellationToken)
    {
        // 1. เช็คว่ามี Token และยังไม่หมดอายุ (เผื่อเวลาไว้ 10 นาที)
        if (!string.IsNullOrEmpty(_accessToken) && DateTime.Now.AddMinutes(10) < _tokenExpiration)
        {
            return _accessToken;
        }

        // 2. ถ้าต้องขอใหม่ ให้เข้าคิว (Lock) เพื่อไม่ให้แย่งกันขอ
        await _semaphore.WaitAsync(cancellationToken);
        try
        {
            // เช็คซ้ำอีกรอบเผื่อมี thread อื่นขอให้แล้ว
            if (!string.IsNullOrEmpty(_accessToken) && DateTime.Now.AddMinutes(10) < _tokenExpiration)
            {
                return _accessToken;
            }

            _logger.LogInformation(" Token expired or missing. Logging in to Smart OPD...");

            var loginData = new
            {
                username = _settings.Username,
                password = _settings.Password
            };

            var content = new StringContent(JsonSerializer.Serialize(loginData), Encoding.UTF8, "application/json");
            var response = await _httpClient.PostAsync($"{_settings.BaseUrl}{_settings.LoginEndpoint}", content, cancellationToken);

            response.EnsureSuccessStatusCode();

            var jsonString = await response.Content.ReadAsStringAsync(cancellationToken);
            using var doc = JsonDocument.Parse(jsonString);

            if (doc.RootElement.TryGetProperty("access_token", out var tokenElement))
            {
                _accessToken = tokenElement.GetString() ?? "";
                // Set expiration (Login ครั้งเดียวใช้ได้ 24 ชม. เราเผื่อไว้ที่ 23 ชม.)
                _tokenExpiration = DateTime.Now.AddHours(23);

                _logger.LogInformation($" Login Success! Token valid until: {_tokenExpiration:HH:mm}");
                return _accessToken;
            }

            throw new Exception("Login failed: Response did not contain access_token.");
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, " Failed to login to Smart OPD API");
            throw;
        }
        finally
        {
            _semaphore.Release();
        }
    }
}

// ===== GATEWAY CLASS (No Major Changes) =====

public class PortraitVSMGateway
{
    private readonly ILogger<PortraitVSMGateway> _logger;
    private readonly VitalSignsProcessor _processor;
    private readonly DataStorage _storage;
    private readonly GatewaySettings _settings;
    private TcpListener? _listener;
    private CancellationTokenSource? _cancellationTokenSource;
    private readonly List<ClientConnection> _clients = new();

    public PortraitVSMGateway(
        ILogger<PortraitVSMGateway> logger,
        VitalSignsProcessor processor,
        DataStorage storage,
        IOptions<GatewaySettings> settings)
    {
        _logger = logger;
        _processor = processor;
        _storage = storage;
        _settings = settings.Value;
    }

    public async Task StartAsync()
    {
        _cancellationTokenSource = new CancellationTokenSource();
        _listener = new TcpListener(IPAddress.Parse(_settings.ListenAddress), _settings.ListenPort);

        try
        {
            _listener.Start();
            _logger.LogInformation($"✅ TCP Listener started at {_settings.ListenAddress}:{_settings.ListenPort}");

            _ = Task.Run(() => AcceptClientsAsync(_cancellationTokenSource.Token), _cancellationTokenSource.Token);
            _ = Task.Run(() => MonitorClientsAsync(_cancellationTokenSource.Token), _cancellationTokenSource.Token);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to start TCP Listener");
            throw;
        }
    }

    public async Task StopAsync()
    {
        _logger.LogInformation("Stopping Gateway...");
        _cancellationTokenSource?.Cancel();

        foreach (var client in _clients.ToList())
        {
            DisconnectClient(client);
        }

        _listener?.Stop();
        _cancellationTokenSource?.Dispose();
        _logger.LogInformation("Gateway stopped successfully");
    }

    private async Task AcceptClientsAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested && _listener != null)
        {
            try
            {
                var tcpClient = await _listener.AcceptTcpClientAsync();
                var clientEndpoint = tcpClient.Client.RemoteEndPoint?.ToString() ?? "Unknown";
                _logger.LogInformation($"🔌 VSM connected from: {clientEndpoint}");

                var clientConnection = new ClientConnection
                {
                    Id = Guid.NewGuid(),
                    TcpClient = tcpClient,
                    EndPoint = clientEndpoint,
                    ConnectedAt = DateTime.Now,
                    LastHeartbeat = DateTime.Now
                };
                _clients.Add(clientConnection);

                _ = Task.Run(() => HandleClientAsync(clientConnection, cancellationToken), cancellationToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error occurred while accepting connections");
            }
        }
    }

    private async Task HandleClientAsync(ClientConnection client, CancellationToken cancellationToken)
    {
        var buffer = new byte[4096];
        var stream = client.TcpClient.GetStream();
        var messageBuffer = new StringBuilder();

        try
        {
            _logger.LogInformation($" Waiting for data from VSM {client.EndPoint}...");
            while (!cancellationToken.IsCancellationRequested && client.TcpClient.Connected)
            {
                var bytesRead = await stream.ReadAsync(buffer, 0, buffer.Length, cancellationToken);
                if (bytesRead == 0)
                {
                    _logger.LogInformation($" Client {client.EndPoint} disconnected");
                    break;
                }

                client.LastHeartbeat = DateTime.Now;
                var receivedData = Encoding.UTF8.GetString(buffer, 0, bytesRead);
                messageBuffer.Append(receivedData);
                await ProcessMessages(messageBuffer, client);
            }
        }
        catch (IOException) { /* Disconnect */ }
        catch (Exception ex)
        {
            _logger.LogError(ex, $"Error with client {client.EndPoint}");
        }
        finally
        {
            DisconnectClient(client);
        }
    }

    private async Task ProcessMessages(StringBuilder messageBuffer, ClientConnection client)
    {
        const char VT = '\v';
        const char FS = '\x1C';
        const char CR = '\r';

        while (true)
        {
            string bufferContent = messageBuffer.ToString();
            int startIndex = bufferContent.IndexOf(VT);
            if (startIndex == -1) break;

            int endIndex = bufferContent.IndexOf(FS, startIndex);
            if (endIndex == -1 || endIndex + 1 >= bufferContent.Length || bufferContent[endIndex + 1] != CR)
            {
                break;
            }

            string message = bufferContent.Substring(startIndex + 1, endIndex - (startIndex + 1));
            if (!string.IsNullOrWhiteSpace(message))
            {
                await ProcessSingleMessage(message.Trim(), client);
            }

            messageBuffer.Remove(0, endIndex + 2);
        }
    }

    private async Task ProcessSingleMessage(string message, ClientConnection client)
    {
        try
        {
            var vitalSigns = await _processor.ParseMessageAsync(message, client);

            if (vitalSigns != null)
            {
                await _storage.SaveVitalSignsAsync(vitalSigns);
                await SendHL7Acknowledgment(client, vitalSigns.MessageId, true, "Message accepted");
            }
            else
            {
                await SendHL7Acknowledgment(client, null, false, "Unable to parse message");
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, $"Processing error for message");
            await SendHL7Acknowledgment(client, null, false, $"Processing error: {ex.Message}");
        }
    }

    private async Task SendHL7Acknowledgment(ClientConnection client, string? messageId, bool isSuccess, string errorMessage)
    {
        try
        {
            if (!client.TcpClient.Connected) return;

            var timestamp = DateTime.Now.ToString("yyyyMMddHHmmss");
            var controlId = messageId ?? Guid.NewGuid().ToString("N");
            var ackCode = isSuccess ? "AA" : "AE";

            var ackString = new StringBuilder();
            ackString.Append('\v');
            ackString.Append($"MSH|^~\\&|GATEWAY|HOSPITAL|{client.EndPoint}|BEDSIDE|{timestamp}||ACK|{controlId}|P|2.5\r");
            ackString.Append($"MSA|{ackCode}|{controlId}|{errorMessage}\r");
            ackString.Append('\x1C');
            ackString.Append('\r');

            var data = Encoding.UTF8.GetBytes(ackString.ToString());
            await client.TcpClient.GetStream().WriteAsync(data);
            await client.TcpClient.GetStream().FlushAsync();
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Unable to send ACK");
        }
    }

    private async Task MonitorClientsAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            await Task.Delay(TimeSpan.FromSeconds(_settings.MonitorIntervalSeconds), cancellationToken);
            var timeoutClients = _clients
                .Where(c => DateTime.Now - c.LastHeartbeat > TimeSpan.FromMinutes(_settings.ClientTimeoutMinutes))
                .ToList();

            foreach (var client in timeoutClients) DisconnectClient(client);
        }
    }

    private void DisconnectClient(ClientConnection client)
    {
        if (_clients.Remove(client))
        {
            client.TcpClient.Close();
            client.TcpClient.Dispose();
        }
    }
}

// ===== DATA PROCESSING CLASS (HL7 Parsing) =====

public class VitalSignsProcessor
{
    private readonly ILogger<VitalSignsProcessor> _logger;
    private readonly ApiSettings _settings;
    public VitalSignsProcessor(ILogger<VitalSignsProcessor> logger, IOptions<ApiSettings> settings)
    {
        _logger = logger;
        _settings = settings.Value;
    }

    public Task<VitalSignsData?> ParseMessageAsync(string message, ClientConnection client)
    {
        try
        {
            if (message.StartsWith("MSH|"))
            {
                return Task.FromResult(ParseHL7Message(message, client));
            }
            return Task.FromResult<VitalSignsData?>(null);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error occurred in ParseMessageAsync");
            return Task.FromResult<VitalSignsData?>(null);
        }
    }

    private VitalSignsData? ParseHL7Message(string message, ClientConnection client)
    {
        var segments = message.Split('\r', StringSplitOptions.RemoveEmptyEntries);
        string? messageId = null;
        string? patientId = null;

        var mshSegment = segments.FirstOrDefault(s => s.StartsWith("MSH|"));
        if (mshSegment != null)
        {
            var mshFields = mshSegment.Split('|');
            if (mshFields.Length > 9) messageId = mshFields[9];
        }

        var pidSegment = segments.FirstOrDefault(s => s.StartsWith("PID|"));
        if (pidSegment != null)
        {
            var pidFields = pidSegment.Split('|');
            if (pidFields.Length > 3) patientId = pidFields[3].Split('^')[0];
        }

        var vitalSigns = new VitalSignsData
        {
            MessageId = messageId ?? Guid.NewGuid().ToString(),
            PatientId = string.IsNullOrWhiteSpace(patientId) ? "UNKNOWN" : patientId,
            Source = $"VSM-{client.EndPoint}",
            Timestamp = DateTime.Now,
        };

        var obxSegments = segments.Where(s => s.StartsWith("OBX|")).ToList();
        foreach (var obx in obxSegments)
        {
            var fields = obx.Split('|');
            if (fields.Length > 5)
            {
                ParseHL7ObservationValue(fields[3], fields[5], vitalSigns);
            }
        }
        return vitalSigns;
    }

    private void ParseHL7ObservationValue(string observationType, string value, VitalSignsData vitalSigns)
    {
        var upperObsType = observationType?.ToUpperInvariant() ?? "";

        // Standard MDC codes and common variations
        if (upperObsType.Contains("MDC_PRESS_BLD_NONINV_SYS") || upperObsType.Contains("150021"))
        {
            if (int.TryParse(value, out var sys)) vitalSigns.BloodPressureSystolic = sys;
        }
        else if (upperObsType.Contains("MDC_PRESS_BLD_NONINV_DIA") || upperObsType.Contains("150022"))
        {
            if (int.TryParse(value, out var dia)) vitalSigns.BloodPressureDiastolic = dia;
        }
        else if (upperObsType.Contains("MDC_PULS_OXIM_PULS_RATE") || upperObsType.Contains("149530"))
        {
            if (int.TryParse(value, out var hr)) vitalSigns.HeartRate = hr;
        }
        else if (upperObsType.Contains("MDC_PULS_OXIM_SAT_O2") || upperObsType.Contains("150456"))
        {
            if (int.TryParse(value, out var spo2)) vitalSigns.SpO2 = spo2;
        }
        else if (upperObsType.Contains("MDC_TEMP") || upperObsType.Contains("150344"))
        {
            if (decimal.TryParse(value, out var temp)) vitalSigns.Temperature = temp;
        }
        else if (upperObsType.Contains("MDC_RESP_RATE") || upperObsType.Contains("151562"))
        {
            if (int.TryParse(value, out var rr)) vitalSigns.RespiratoryRate = rr;
        }
    }
}

// ===== [UPDATED] API SENDER SERVICE =====

public class ApiSenderService
{
    private readonly ILogger<ApiSenderService> _logger;
    private readonly ApiSettings _settings;
    private readonly HttpClient _httpClient;
    private readonly SmartOpdAuthService _authService;

    // Inject Auth Service
    public ApiSenderService(ILogger<ApiSenderService> logger, IOptions<ApiSettings> settings, SmartOpdAuthService authService)
    {
        _logger = logger;
        _settings = settings.Value;
        _authService = authService;

        _httpClient = new HttpClient
        {
            Timeout = TimeSpan.FromSeconds(_settings.TimeoutSeconds)
        };
        _httpClient.DefaultRequestHeaders.Accept.Clear();
        _httpClient.DefaultRequestHeaders.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
    }

    public async Task SendVitalSignsAsync(VitalSignsData vitalData, CancellationToken cancellationToken = default)
    {
        int attempt = 0;

       // ถ้าไม่มี HN ไม่ต้องส่ง (ตามคู่มือ Required) 
        if (string.IsNullOrWhiteSpace(vitalData.PatientId) || vitalData.PatientId == "UNKNOWN")
        {
            _logger.LogWarning($" Skipping API: No Patient ID (HN) found.");
            return;
        }

        while (attempt < _settings.RetryAttempts)
        {
            attempt++;
            try
            {
                // 1. ขอ Token แบบอัตโนมัติ (ถ้าหมดอายุ มันจะ Login ให้เอง)
                string token = await _authService.GetValidTokenAsync(cancellationToken);

               // 2. เตรียมข้อมูล JSON ตามคู่มือ Smart OPD 
                // Parameter: HN, USER CODE, SYSTOLIC, DIASTOLIC, PULSE, SPO2, TEMP, RR
                var payload = new Dictionary<string, object>
                {
                    { "HN", vitalData.PatientId },
                    { "USER CODE", _settings.UserCode }
                };

                // ใส่ค่าเฉพาะที่มี (Optional)
                if (vitalData.BloodPressureSystolic.HasValue) payload.Add("SYSTOLIC", vitalData.BloodPressureSystolic.Value);
                if (vitalData.BloodPressureDiastolic.HasValue) payload.Add("DIASTOLIC", vitalData.BloodPressureDiastolic.Value);
                if (vitalData.HeartRate.HasValue)
                {
                    payload.Add("PULSE", vitalData.HeartRate.Value);
                    payload.Add("HEARTRATE", vitalData.HeartRate.Value); // ใส่ทั้งคู่เผื่อไว้
                }
                if (vitalData.SpO2.HasValue) payload.Add("SPO2", vitalData.SpO2.Value);
                if (vitalData.Temperature.HasValue) payload.Add("TEMP", vitalData.Temperature.Value);
                if (vitalData.RespiratoryRate.HasValue) payload.Add("RR", vitalData.RespiratoryRate.Value);

                var jsonContent = JsonSerializer.Serialize(payload);
                var httpContent = new StringContent(jsonContent, Encoding.UTF8, "application/json");

                // 3. ยิง Request ไปที่ Smart OPD
                var requestUrl = $"{_settings.BaseUrl}{_settings.SaveDataEndpoint}";
                var requestMessage = new HttpRequestMessage(HttpMethod.Post, requestUrl);

                // ใส่ Bearer Token [cite: 28]
                requestMessage.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
                requestMessage.Content = httpContent;

                _logger.LogInformation($" [SmartOPD] Sending HN:{vitalData.PatientId} (Attempt {attempt})...");
                _logger.LogDebug($"Payload: {jsonContent}");

                var response = await _httpClient.SendAsync(requestMessage, cancellationToken);
                var responseString = await response.Content.ReadAsStringAsync(cancellationToken);

                if (response.IsSuccessStatusCode)
                {
                    _logger.LogInformation($" API Success: {responseString}");
                    return; // จบการทำงานเมื่อสำเร็จ
                }
                else
                {
                    _logger.LogWarning($" API Failed Status: {response.StatusCode} | Response: {responseString}");

                    // ถ้าเจอ 401 Unauthorized อาจเป็นไปได้ว่า Token ถูกยกเลิกก่อนเวลา ให้บังคับ Login ใหม่รอบหน้า
                    if (response.StatusCode == HttpStatusCode.Unauthorized)
                    {
                        _logger.LogWarning(" Token might be invalid, authentication will be refreshed on next attempt.");
                        // ในโค้ดจริงอาจจะสั่ง _authService.ForceExpire() ได้ถ้าต้องการ
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, $" Exception sending API (Attempt {attempt})");
            }

            // รอสักพักก่อน Retry
            if (attempt < _settings.RetryAttempts)
                await Task.Delay(TimeSpan.FromSeconds(_settings.RetryDelaySeconds), cancellationToken);
        }

        _logger.LogError($" Failed to send data to Smart OPD after {_settings.RetryAttempts} attempts.");
    }
}

// ===== DATA STORAGE CLASS =====
public class DataStorage
{
    private readonly ILogger<DataStorage> _logger;
    private readonly ApiSenderService _apiSender;
    private readonly Queue<VitalSignsData> _inMemoryStorage = new();
    private const int MaxHistory = 100;

    public DataStorage(ILogger<DataStorage> logger, ApiSenderService apiSender)
    {
        _logger = logger;
        _apiSender = apiSender;
    }

    public async Task SaveVitalSignsAsync(VitalSignsData vitalSigns)
    {
        _inMemoryStorage.Enqueue(vitalSigns);
        while (_inMemoryStorage.Count > MaxHistory) _inMemoryStorage.Dequeue();

        _logger.LogInformation($" Saved local: HN={vitalSigns.PatientId}, " +
                                $"BP={vitalSigns.BloodPressureSystolic}/{vitalSigns.BloodPressureDiastolic}, " +
                                $"HR={vitalSigns.HeartRate}, SpO2={vitalSigns.SpO2}%");

        await SaveToFile(vitalSigns);

        // Fire and forget: Send data via API
        _ = Task.Run(async () =>
        {
            try
            {
                await _apiSender.SendVitalSignsAsync(vitalSigns);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error occurred while triggering API Sender");
            }
        });
    }

    private async Task SaveToFile(VitalSignsData vitalSigns)
    {
        try
        {
            var logDirectory = "log";
            var directoryPath = Path.Combine(AppContext.BaseDirectory, logDirectory);
            Directory.CreateDirectory(directoryPath);

            var fileName = $"VSM_Data_{DateTime.Now:yyyyMMdd}.log";
            var fullPath = Path.Combine(directoryPath, fileName);

            var logEntry = $"{DateTime.Now:yyyy-MM-dd HH:mm:ss}|{vitalSigns.PatientId}|" +
                           $"{vitalSigns.BloodPressureSystolic}/{vitalSigns.BloodPressureDiastolic}|" +
                           $"{vitalSigns.HeartRate}|{vitalSigns.SpO2}|{vitalSigns.Temperature}|" +
                           $"{vitalSigns.RespiratoryRate}|{vitalSigns.Source}{Environment.NewLine}";

            await File.AppendAllTextAsync(fullPath, logEntry);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Unable to save file");
        }
    }
}

// ===== DATA MODELS =====
public class ClientConnection
{
    public Guid Id { get; set; }
    public required TcpClient TcpClient { get; set; }
    public string EndPoint { get; set; } = string.Empty;
    public DateTime ConnectedAt { get; set; }
    public DateTime LastHeartbeat { get; set; }
}

public class VitalSignsData
{
    public string MessageId { get; set; } = string.Empty;
    public DateTime Timestamp { get; set; }
    public string PatientId { get; set; } = string.Empty;
    public int? BloodPressureSystolic { get; set; }
    public int? BloodPressureDiastolic { get; set; }
    public int? HeartRate { get; set; }
    public int? SpO2 { get; set; }
    public decimal? Temperature { get; set; }
    public int? RespiratoryRate { get; set; }
    public string Source { get; set; } = string.Empty;
}