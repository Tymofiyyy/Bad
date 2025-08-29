// lib/screens/energy_chart_screen.dart - ПОВНІСТЮ РЕАКТИВНИЙ
import 'package:flutter/material.dart';
import 'package:fl_chart/fl_chart.dart';
import 'package:intl/intl.dart';
import 'package:provider/provider.dart';
import 'dart:async';
import 'dart:math';
import '../models/device.dart';
import '../models/energy_data.dart';
import '../services/energy_service.dart';
import '../providers/mqtt_provider.dart';
import '../providers/device_provider.dart';
import 'dart:core';

class EnergyChartScreen extends StatefulWidget {
  final Device device;

  const EnergyChartScreen({super.key, required this.device});

  @override
  State<EnergyChartScreen> createState() => _EnergyChartScreenState();
}

class _EnergyChartScreenState extends State<EnergyChartScreen>
    with SingleTickerProviderStateMixin {
  List<EnergyData> _allData = [];
  List<EnergyData> _filteredData = [];
  String _selectedPeriod = '1h';
  bool _isLoading = true;
  StreamSubscription? _mqttSubscription;
  StreamSubscription? _deviceSubscription;
  final EnergyService _energyService = EnergyService();

  // Анімація для нових точок
  late AnimationController _animationController;
  late Animation<double> _pulseAnimation;

  // Статистика
  int _dataReceived = 0;
  DateTime? _lastDataTime;
  double? _lastPowerValue;
  double? _lastEnergyValue;

  // Stream controller для локальних оновлень
  final StreamController<void> _updateController =
      StreamController<void>.broadcast();

  final Map<String, String> _periodOptions = {
    '1h': '1 година',
    '6h': '6 годин',
    '24h': '24 години',
    '7d': '7 днів',
    '30d': '30 днів',
    'all': 'Весь час',
  };

  @override
  void initState() {
    super.initState();

    // Ініціалізуємо анімацію
    _animationController = AnimationController(
      duration: const Duration(milliseconds: 500),
      vsync: this,
    );

    _pulseAnimation = Tween<double>(
      begin: 1.0,
      end: 1.2,
    ).animate(CurvedAnimation(
      parent: _animationController,
      curve: Curves.easeInOut,
    ));

    _animationController.repeat(reverse: true);

    // Завантажуємо початкові дані
    _loadData();

    // Підписуємось на оновлення
    _setupListeners();
  }

  void _setupListeners() {
    // Слухаємо MQTT повідомлення в реальному часі
    final mqttProvider = context.read<MqttProvider>();
    _mqttSubscription = mqttProvider.energyStream.listen((data) {
      if (data['deviceId'] == widget.device.deviceId) {
        debugPrint(
            '📊 Real-time MQTT data: ${data['powerKw']} kW at ${data['timestamp']}');

        // Анімуємо отримання нових даних
        _animationController.forward().then((_) {
          _animationController.reverse();
        });

        _dataReceived++;
        _lastDataTime = data['timestamp'] as DateTime;

        // Перевіряємо чи змінились значення
        final newPower = data['powerKw'] as double;
        final newEnergy = data['energyKwh'] as double;

        bool hasChanges = false;

        if (_lastPowerValue == null ||
            (_lastPowerValue! - newPower).abs() > 0.001) {
          hasChanges = true;
          _lastPowerValue = newPower;
        }

        if (_lastEnergyValue == null ||
            (_lastEnergyValue! - newEnergy).abs() > 0.001) {
          hasChanges = true;
          _lastEnergyValue = newEnergy;
        }

        // Якщо є зміни - оновлюємо дані і UI
        if (hasChanges && mounted) {
          _loadData().then((_) {
            // Сповіщаємо про оновлення
            _updateController.add(null);
          });
        }
      }
    });

    // Також слухаємо оновлення статусу пристрою
    _deviceSubscription =
        Stream.periodic(const Duration(milliseconds: 500)).listen((_) {
      if (!mounted) return;

      // Отримуємо оновлений пристрій
      final deviceProvider = context.read<DeviceProvider>();
      final currentDevice = deviceProvider.devices.firstWhere(
        (d) => d.deviceId == widget.device.deviceId,
        orElse: () => widget.device,
      );

      // Перевіряємо чи змінились значення потужності/енергії
      if (currentDevice.status != null) {
        final newPower = currentDevice.status!.powerKw;
        final newEnergy = currentDevice.status!.energyKwh;

        bool hasChanges = false;

        if (newPower != null &&
            (_lastPowerValue == null ||
                (_lastPowerValue! - newPower).abs() > 0.001)) {
          hasChanges = true;
          _lastPowerValue = newPower;
        }

        if (newEnergy != null &&
            (_lastEnergyValue == null ||
                (_lastEnergyValue! - newEnergy).abs() > 0.001)) {
          hasChanges = true;
          _lastEnergyValue = newEnergy;
        }

        if (hasChanges) {
          // Додаємо нову точку даних
          final energyData = EnergyData(
            deviceId: widget.device.deviceId,
            powerKw: newPower ?? 0.0,
            energyKwh: newEnergy ?? 0.0,
            timestamp: DateTime.now(),
          );

          // Додаємо до локального списку одразу для швидкого відображення
          if (!_allData.any((d) =>
              d.timestamp.difference(energyData.timestamp).inSeconds.abs() <
                  2 &&
              (d.powerKw - energyData.powerKw).abs() < 0.001)) {
            setState(() {
              _allData.add(energyData);
              _allData.sort((a, b) => a.timestamp.compareTo(b.timestamp));
              _filterData();
            });

            // Зберігаємо асинхронно
            _energyService.addEnergyData(widget.device.deviceId, energyData);
          }
        }
      }
    });
  }

  @override
  void dispose() {
    _animationController.dispose();
    _mqttSubscription?.cancel();
    _deviceSubscription?.cancel();
    _updateController.close();
    super.dispose();
  }

  Future<void> _loadData() async {
    if (!mounted) return;

    // Не ставимо isLoading після першого завантаження
    if (_allData.isEmpty) {
      setState(() => _isLoading = true);
    }

    try {
      final data = await _energyService.getEnergyData(widget.device.deviceId);

      if (mounted) {
        setState(() {
          _allData = data;
          _filterData();
          _isLoading = false;
        });
      }
    } catch (e) {
      if (mounted) {
        setState(() => _isLoading = false);
      }
    }
  }

  void _filterData() {
    final now = DateTime.now();

    switch (_selectedPeriod) {
      case '1h':
        _filteredData = _allData.lastHours(1);
        break;
      case '6h':
        _filteredData = _allData.lastHours(6);
        break;
      case '24h':
        _filteredData = _allData.lastHours(24);
        break;
      case '7d':
        _filteredData = _allData.lastDays(7);
        break;
      case '30d':
        _filteredData = _allData.lastDays(30);
        break;
      case 'all':
        _filteredData = List.from(_allData);
        break;
    }

    _filteredData.sort((a, b) => a.timestamp.compareTo(b.timestamp));
  }

  Future<void> _generateTestData() async {
    await _energyService.generateTestData(widget.device.deviceId);
    await _loadData();

    if (mounted) {
      ScaffoldMessenger.of(context).showSnackBar(
        const SnackBar(content: Text('✅ Тестові дані згенеровано')),
      );
    }
  }

  Future<void> _clearData() async {
    await _energyService.clearData(widget.device.deviceId);
    _dataReceived = 0;
    _lastDataTime = null;
    _lastPowerValue = null;
    _lastEnergyValue = null;
    await _loadData();

    if (mounted) {
      ScaffoldMessenger.of(context).showSnackBar(
        const SnackBar(content: Text('🗑️ Дані очищено')),
      );
    }
  }

  @override
  Widget build(BuildContext context) {
    return Consumer2<MqttProvider, DeviceProvider>(
      builder: (context, mqttProvider, deviceProvider, _) {
        // Отримуємо актуальний пристрій
        final currentDevice = deviceProvider.devices.firstWhere(
          (d) => d.deviceId == widget.device.deviceId,
          orElse: () => widget.device,
        );

        return Scaffold(
          appBar: AppBar(
            title: Text('Енергія - ${currentDevice.name}'),
            backgroundColor: const Color(0xFF3B82F6),
            foregroundColor: Colors.white,
            actions: [
              // Індикатор реального часу з анімацією
              AnimatedBuilder(
                animation: _pulseAnimation,
                builder: (context, child) {
                  return Transform.scale(
                    scale:
                        mqttProvider.isConnected ? _pulseAnimation.value : 1.0,
                    child: Container(
                      padding: const EdgeInsets.symmetric(
                          horizontal: 8, vertical: 4),
                      margin: const EdgeInsets.all(8),
                      decoration: BoxDecoration(
                        color: mqttProvider.isConnected
                            ? Colors.green
                            : Colors.red,
                        borderRadius: BorderRadius.circular(12),
                      ),
                      child: Row(
                        mainAxisSize: MainAxisSize.min,
                        children: [
                          Icon(
                            mqttProvider.isConnected
                                ? Icons.wifi
                                : Icons.wifi_off,
                            size: 16,
                            color: Colors.white,
                          ),
                          const SizedBox(width: 4),
                          Text(
                            mqttProvider.isConnected ? 'LIVE' : 'OFFLINE',
                            style: const TextStyle(
                              fontSize: 10,
                              fontWeight: FontWeight.bold,
                              color: Colors.white,
                            ),
                          ),
                        ],
                      ),
                    ),
                  );
                },
              ),
              IconButton(
                icon: const Icon(Icons.refresh),
                onPressed: _loadData,
                tooltip: 'Оновити',
              ),
              PopupMenuButton<String>(
                onSelected: (value) {
                  if (value == 'generate') {
                    _generateTestData();
                  } else if (value == 'clear') {
                    _clearData();
                  }
                },
                itemBuilder: (context) => [
                  const PopupMenuItem(
                    value: 'generate',
                    child: Row(
                      children: [
                        Icon(Icons.science, color: Colors.blue),
                        SizedBox(width: 8),
                        Text('Тестові дані'),
                      ],
                    ),
                  ),
                  const PopupMenuItem(
                    value: 'clear',
                    child: Row(
                      children: [
                        Icon(Icons.delete_outline, color: Colors.red),
                        SizedBox(width: 8),
                        Text('Очистити'),
                      ],
                    ),
                  ),
                ],
              ),
            ],
          ),
          body: _isLoading
              ? const Center(child: CircularProgressIndicator())
              : Column(
                  children: [
                    // Статус панель з реальними даними
                    _buildStatusPanel(currentDevice, mqttProvider.isConnected),

                    // Селектор періоду
                    _buildPeriodSelector(),

                    // Статистика
                    if (_filteredData.isNotEmpty) _buildStatistics(),

                    const SizedBox(height: 8),

                    // Графіки - оновлюються автоматично через setState
                    Expanded(
                      child: _filteredData.length < 2
                          ? _buildEmptyState()
                          : _buildCharts(currentDevice),
                    ),
                  ],
                ),
        );
      },
    );
  }

  Widget _buildStatusPanel(Device device, bool isConnected) {
    final hasData = _allData.isNotEmpty;
    final currentPower = device.status?.powerKw ?? 0.0;
    final currentEnergy = device.status?.energyKwh ?? 0.0;

    return Container(
      padding: const EdgeInsets.all(12),
      margin: const EdgeInsets.all(8),
      decoration: BoxDecoration(
        color: hasData ? Colors.green[50] : Colors.orange[50],
        borderRadius: BorderRadius.circular(8),
        border: Border.all(
          color: hasData ? Colors.green : Colors.orange,
        ),
      ),
      child: Row(
        children: [
          Icon(
            hasData ? Icons.show_chart : Icons.hourglass_empty,
            color: hasData ? Colors.green : Colors.orange,
          ),
          const SizedBox(width: 12),
          Expanded(
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Text(
                  hasData
                      ? 'Дані оновлюються в реальному часі'
                      : 'Очікування даних...',
                  style: const TextStyle(fontWeight: FontWeight.bold),
                ),
                Text(
                  hasData
                      ? 'Точок даних: ${_allData.length} | Отримано: $_dataReceived'
                      : 'Увімкніть реле або згенеруйте тестові дані',
                  style: const TextStyle(fontSize: 12),
                ),
                if (_lastDataTime != null)
                  Text(
                    'Останнє оновлення: ${DateFormat('HH:mm:ss').format(_lastDataTime!)}',
                    style: const TextStyle(fontSize: 11, color: Colors.grey),
                  ),
              ],
            ),
          ),
          // Поточні значення з анімацією
          AnimatedContainer(
            duration: const Duration(milliseconds: 300),
            padding: const EdgeInsets.all(8),
            decoration: BoxDecoration(
              color: Colors.white,
              borderRadius: BorderRadius.circular(8),
              boxShadow: [
                BoxShadow(
                  color: Colors.black.withOpacity(0.1),
                  blurRadius: 4,
                  offset: const Offset(0, 2),
                ),
              ],
            ),
            child: Column(
              children: [
                AnimatedSwitcher(
                  duration: const Duration(milliseconds: 500),
                  child: Text(
                    '${currentPower.toStringAsFixed(2)} kW',
                    key: ValueKey(currentPower),
                    style: const TextStyle(
                      fontWeight: FontWeight.bold,
                      fontSize: 16,
                      color: Colors.orange,
                    ),
                  ),
                ),
                const Text(
                  'Зараз',
                  style: TextStyle(fontSize: 10, color: Colors.grey),
                ),
              ],
            ),
          ),
        ],
      ),
    );
  }

  Widget _buildPeriodSelector() {
    return Container(
      padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 8),
      child: SingleChildScrollView(
        scrollDirection: Axis.horizontal,
        child: Row(
          children: _periodOptions.entries.map((entry) {
            return Padding(
              padding: const EdgeInsets.only(right: 8),
              child: ChoiceChip(
                label: Text(entry.value),
                selected: _selectedPeriod == entry.key,
                onSelected: (selected) {
                  if (selected) {
                    setState(() {
                      _selectedPeriod = entry.key;
                      _filterData();
                    });
                  }
                },
              ),
            );
          }).toList(),
        ),
      ),
    );
  }

  Widget _buildStatistics() {
    final minPower = _filteredData.map((e) => e.powerKw).reduce(min);
    final maxPower = _filteredData.map((e) => e.powerKw).reduce(max);
    final lastPower = _filteredData.last.powerKw;
    final lastEnergy = _filteredData.last.energyKwh;

    return Container(
      padding: const EdgeInsets.symmetric(horizontal: 16),
      child: Row(
        mainAxisAlignment: MainAxisAlignment.spaceEvenly,
        children: [
          _StatCard(
            title: 'Мінімум',
            value: '${minPower.toStringAsFixed(2)} kW',
            icon: Icons.arrow_downward,
            color: Colors.blue,
          ),
          _StatCard(
            title: 'Максимум',
            value: '${maxPower.toStringAsFixed(2)} kW',
            icon: Icons.arrow_upward,
            color: Colors.red,
          ),
          AnimatedSwitcher(
            duration: const Duration(milliseconds: 300),
            child: _StatCard(
              key: ValueKey(lastPower),
              title: 'Остання',
              value: '${lastPower.toStringAsFixed(2)} kW',
              icon: Icons.flash_on,
              color: Colors.orange,
            ),
          ),
          AnimatedSwitcher(
            duration: const Duration(milliseconds: 300),
            child: _StatCard(
              key: ValueKey(lastEnergy),
              title: 'Енергія',
              value: '${lastEnergy.toStringAsFixed(1)} kWh',
              icon: Icons.battery_full,
              color: Colors.green,
            ),
          ),
        ],
      ),
    );
  }

  Widget _buildEmptyState() {
    return Center(
      child: Column(
        mainAxisAlignment: MainAxisAlignment.center,
        children: [
          Icon(
            Icons.hourglass_empty,
            size: 80,
            color: Colors.grey[300],
          ),
          const SizedBox(height: 16),
          Text(
            _filteredData.isEmpty
                ? 'Дані збираються автоматично'
                : 'Потрібно мінімум 2 точки (є ${_filteredData.length})',
            style: const TextStyle(fontSize: 16, color: Colors.grey),
          ),
          const SizedBox(height: 8),
          const Text(
            'Зачекайте 10-15 секунд',
            style: TextStyle(fontSize: 14, color: Colors.grey),
          ),
          const SizedBox(height: 24),
          ElevatedButton.icon(
            onPressed: _generateTestData,
            icon: const Icon(Icons.science),
            label: const Text('Згенерувати тестові дані'),
            style: ElevatedButton.styleFrom(
              backgroundColor: Colors.blue,
            ),
          ),
        ],
      ),
    );
  }

  Widget _buildCharts(Device device) {
    return SingleChildScrollView(
      padding: const EdgeInsets.all(16),
      child: Column(
        children: [
          _ChartCard(
            title: 'Потужність (kW)',
            subtitle: 'Оновлюється автоматично',
            isLive: true,
            child: SizedBox(
              height: 200,
              child: _buildPowerChart(),
            ),
          ),
          const SizedBox(height: 16),
          _ChartCard(
            title: 'Накопичена енергія (kWh)',
            subtitle: 'Оновлюється автоматично',
            isLive: true,
            child: SizedBox(
              height: 200,
              child: _buildEnergyChart(),
            ),
          ),
        ],
      ),
    );
  }

  Widget _buildPowerChart() {
    if (_filteredData.length < 2) return const SizedBox();

    final spots = _filteredData.map((data) {
      return FlSpot(
        data.timestamp.millisecondsSinceEpoch.toDouble(),
        data.powerKw,
      );
    }).toList();

    final double minX = spots.first.x;
    final double maxX = spots.last.x;
    final powers = spots.map((s) => s.y).toList();
    final double maxY = powers.reduce(max) * 1.2;
    const double minY = 0;

    return LineChart(
      LineChartData(
        gridData: const FlGridData(show: true),
        titlesData: FlTitlesData(
          bottomTitles: AxisTitles(
            sideTitles: SideTitles(
              showTitles: true,
              reservedSize: 30,
              interval: (maxX - minX) / 4,
              getTitlesWidget: (value, meta) {
                final date = DateTime.fromMillisecondsSinceEpoch(value.toInt());
                return SideTitleWidget(
                  axisSide: meta.axisSide,
                  child: Text(
                    DateFormat('HH:mm').format(date),
                    style: const TextStyle(fontSize: 10),
                  ),
                );
              },
            ),
          ),
          leftTitles: AxisTitles(
            sideTitles: SideTitles(
              showTitles: true,
              reservedSize: 40,
              getTitlesWidget: (value, meta) {
                return Text(
                  value.toStringAsFixed(1),
                  style: const TextStyle(fontSize: 12),
                );
              },
            ),
          ),
          rightTitles:
              const AxisTitles(sideTitles: SideTitles(showTitles: false)),
          topTitles:
              const AxisTitles(sideTitles: SideTitles(showTitles: false)),
        ),
        borderData: FlBorderData(show: true),
        minX: minX,
        maxX: maxX,
        minY: minY,
        maxY: maxY > 0 ? maxY : 5,
        lineBarsData: [
          LineChartBarData(
            spots: spots,
            isCurved: true,
            curveSmoothness: 0.3,
            color: Colors.orange,
            barWidth: 3,
            dotData: FlDotData(
              show: spots.length <= 50,
              getDotPainter: (spot, percent, barData, index) {
                // Виділяємо останню точку
                final isLast = index == spots.length - 1;
                return FlDotCirclePainter(
                  radius: isLast ? 5 : 3,
                  color:
                      isLast ? Colors.orange : Colors.orange.withOpacity(0.8),
                  strokeWidth: isLast ? 2 : 1,
                  strokeColor: Colors.white,
                );
              },
            ),
            belowBarData: BarAreaData(
              show: true,
              gradient: LinearGradient(
                colors: [
                  Colors.orange.withOpacity(0.3),
                  Colors.orange.withOpacity(0.1),
                ],
                begin: Alignment.topCenter,
                end: Alignment.bottomCenter,
              ),
            ),
          ),
        ],
        lineTouchData: LineTouchData(
          touchTooltipData: LineTouchTooltipData(
            fitInsideHorizontally: true,
            fitInsideVertically: true,
            getTooltipItems: (spots) {
              return spots.map((spot) {
                final date =
                    DateTime.fromMillisecondsSinceEpoch(spot.x.toInt());
                return LineTooltipItem(
                  '${spot.y.toStringAsFixed(2)} kW\n${DateFormat('HH:mm:ss').format(date)}',
                  const TextStyle(color: Colors.white, fontSize: 12),
                );
              }).toList();
            },
          ),
        ),
      ),
    );
  }

  Widget _buildEnergyChart() {
    if (_filteredData.length < 2) return const SizedBox();

    final spots = _filteredData.map((data) {
      return FlSpot(
        data.timestamp.millisecondsSinceEpoch.toDouble(),
        data.energyKwh,
      );
    }).toList();

    final double minX = spots.first.x;
    final double maxX = spots.last.x;
    final energies = spots.map((s) => s.y).toList();
    final double minY = energies.reduce(min) * 0.9;
    final double maxY = energies.reduce(max) * 1.1;

    return LineChart(
      LineChartData(
        gridData: const FlGridData(show: true),
        titlesData: FlTitlesData(
          bottomTitles: AxisTitles(
            sideTitles: SideTitles(
              showTitles: true,
              reservedSize: 30,
              interval: (maxX - minX) / 4,
              getTitlesWidget: (value, meta) {
                final date = DateTime.fromMillisecondsSinceEpoch(value.toInt());
                return SideTitleWidget(
                  axisSide: meta.axisSide,
                  child: Text(
                    DateFormat('HH:mm').format(date),
                    style: const TextStyle(fontSize: 10),
                  ),
                );
              },
            ),
          ),
          leftTitles: AxisTitles(
            sideTitles: SideTitles(
              showTitles: true,
              reservedSize: 50,
              getTitlesWidget: (value, meta) {
                return Text(
                  value.toStringAsFixed(2),
                  style: const TextStyle(fontSize: 12),
                );
              },
            ),
          ),
          rightTitles:
              const AxisTitles(sideTitles: SideTitles(showTitles: false)),
          topTitles:
              const AxisTitles(sideTitles: SideTitles(showTitles: false)),
        ),
        borderData: FlBorderData(show: true),
        minX: minX,
        maxX: maxX,
        minY: minY >= 0 ? minY : 0,
        maxY: maxY > 0 ? maxY : 10,
        lineBarsData: [
          LineChartBarData(
            spots: spots,
            isCurved: true,
            curveSmoothness: 0.3,
            color: Colors.green,
            barWidth: 3,
            dotData: FlDotData(
              show: spots.length <= 50,
              getDotPainter: (spot, percent, barData, index) {
                // Виділяємо останню точку
                final isLast = index == spots.length - 1;
                return FlDotCirclePainter(
                  radius: isLast ? 5 : 3,
                  color: isLast ? Colors.green : Colors.green.withOpacity(0.8),
                  strokeWidth: isLast ? 2 : 1,
                  strokeColor: Colors.white,
                );
              },
            ),
            belowBarData: BarAreaData(
              show: true,
              gradient: LinearGradient(
                colors: [
                  Colors.green.withOpacity(0.3),
                  Colors.green.withOpacity(0.1),
                ],
                begin: Alignment.topCenter,
                end: Alignment.bottomCenter,
              ),
            ),
          ),
        ],
        lineTouchData: LineTouchData(
          touchTooltipData: LineTouchTooltipData(
            fitInsideHorizontally: true,
            fitInsideVertically: true,
            getTooltipItems: (spots) {
              return spots.map((spot) {
                final date =
                    DateTime.fromMillisecondsSinceEpoch(spot.x.toInt());
                return LineTooltipItem(
                  '${spot.y.toStringAsFixed(2)} kWh\n${DateFormat('HH:mm:ss').format(date)}',
                  const TextStyle(color: Colors.white, fontSize: 12),
                );
              }).toList();
            },
          ),
        ),
      ),
    );
  }
}

class _StatCard extends StatelessWidget {
  final String title;
  final String value;
  final IconData icon;
  final Color color;

  const _StatCard({
    super.key,
    required this.title,
    required this.value,
    required this.icon,
    required this.color,
  });

  @override
  Widget build(BuildContext context) {
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(8),
        child: Column(
          children: [
            Icon(icon, color: color, size: 20),
            const SizedBox(height: 4),
            Text(
              title,
              style: const TextStyle(fontSize: 9, color: Colors.grey),
            ),
            Text(
              value,
              style: const TextStyle(
                fontSize: 12,
                fontWeight: FontWeight.bold,
              ),
            ),
          ],
        ),
      ),
    );
  }
}

class _ChartCard extends StatelessWidget {
  final String title;
  final String? subtitle;
  final Widget child;
  final bool isLive;

  const _ChartCard({
    required this.title,
    this.subtitle,
    required this.child,
    this.isLive = false,
  });

  @override
  Widget build(BuildContext context) {
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(16),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Row(
              mainAxisAlignment: MainAxisAlignment.spaceBetween,
              children: [
                Text(
                  title,
                  style: const TextStyle(
                    fontSize: 16,
                    fontWeight: FontWeight.bold,
                  ),
                ),
                if (isLive)
                  Row(
                    children: [
                      Container(
                        width: 8,
                        height: 8,
                        decoration: BoxDecoration(
                          color: Colors.green,
                          shape: BoxShape.circle,
                          boxShadow: [
                            BoxShadow(
                              color: Colors.green.withOpacity(0.5),
                              blurRadius: 4,
                              spreadRadius: 1,
                            ),
                          ],
                        ),
                      ),
                      const SizedBox(width: 4),
                      if (subtitle != null)
                        Text(
                          subtitle!,
                          style: const TextStyle(
                            fontSize: 10,
                            color: Colors.green,
                          ),
                        ),
                    ],
                  ),
              ],
            ),
            const SizedBox(height: 16),
            child,
          ],
        ),
      ),
    );
  }
}
