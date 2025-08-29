// lib/services/energy_service.dart - ПРОСТИЙ БЕЗ БЛОКУВАНЬ
import 'dart:convert';
import 'package:shared_preferences/shared_preferences.dart';
import '../models/energy_data.dart';
import 'dart:core';

class EnergyService {
  static final EnergyService _instance = EnergyService._internal();
  factory EnergyService() => _instance;
  EnergyService._internal();

  // Кеш для швидкого доступу
  final Map<String, List<EnergyData>> _cache = {};

  // ПРОСТО ДОДАЄМО ДАНІ БЕЗ ПЕРЕВІРОК
  Future<void> addEnergyData(String deviceId, EnergyData data) async {
    try {
      // Ініціалізуємо кеш якщо потрібно
      if (!_cache.containsKey(deviceId)) {
        await _loadFromStorage(deviceId);
        if (!_cache.containsKey(deviceId)) {
          _cache[deviceId] = [];
        }
      }

      // ПРОСТО ДОДАЄМО - БЕЗ ПЕРЕВІРОК
      _cache[deviceId]!.add(data);

      print(
          'EnergyService: Added point #${_cache[deviceId]!.length} - ${data.powerKw} kW at ${data.timestamp.toString().substring(11, 19)}');

      // Сортуємо за часом
      _cache[deviceId]!.sort((a, b) => a.timestamp.compareTo(b.timestamp));

      // Видаляємо дуже старі (більше 7 днів)
      final cutoffDate = DateTime.now().subtract(const Duration(days: 7));
      _cache[deviceId]!.removeWhere((d) => d.timestamp.isBefore(cutoffDate));

      // Обмежуємо до 2000 записів
      if (_cache[deviceId]!.length > 2000) {
        _cache[deviceId] =
            _cache[deviceId]!.sublist(_cache[deviceId]!.length - 2000);
      }

      // Зберігаємо кожні 10 записів
      if (_cache[deviceId]!.length % 10 == 0) {
        await _saveToStorage(deviceId);
      }
    } catch (e) {
      print('EnergyService: Error adding data: $e');
    }
  }

  // Отримати дані
  Future<List<EnergyData>> getEnergyData(String deviceId) async {
    try {
      if (!_cache.containsKey(deviceId)) {
        await _loadFromStorage(deviceId);
      }

      final data = _cache[deviceId] ?? [];
      return List.from(data);
    } catch (e) {
      print('EnergyService: Error getting data: $e');
      return [];
    }
  }

  // Очистити
  Future<void> clearData(String deviceId) async {
    try {
      _cache.remove(deviceId);

      final prefs = await SharedPreferences.getInstance();
      await prefs.remove('energy_$deviceId');

      print('EnergyService: Data cleared');
    } catch (e) {
      print('EnergyService: Error clearing: $e');
    }
  }

  // Зберегти
  Future<void> _saveToStorage(String deviceId) async {
    try {
      final prefs = await SharedPreferences.getInstance();
      final data = _cache[deviceId] ?? [];

      if (data.isEmpty) return;

      final toSave =
          data.length > 1000 ? data.sublist(data.length - 1000) : data;
      final jsonList = toSave.map((e) => e.toJson()).toList();

      await prefs.setString('energy_$deviceId', json.encode(jsonList));
      print('EnergyService: Saved ${toSave.length} points');
    } catch (e) {
      print('EnergyService: Error saving: $e');
    }
  }

  // Завантажити
  Future<void> _loadFromStorage(String deviceId) async {
    try {
      final prefs = await SharedPreferences.getInstance();
      final jsonString = prefs.getString('energy_$deviceId');

      if (jsonString != null && jsonString.isNotEmpty) {
        final jsonList = json.decode(jsonString) as List;
        _cache[deviceId] = jsonList.map((e) => EnergyData.fromJson(e)).toList();
        _cache[deviceId]!.sort((a, b) => a.timestamp.compareTo(b.timestamp));
        print('EnergyService: Loaded ${_cache[deviceId]!.length} points');
      } else {
        _cache[deviceId] = [];
      }
    } catch (e) {
      print('EnergyService: Error loading: $e');
      _cache[deviceId] = [];
    }
  }

  // Тестові дані
  Future<void> generateTestData(String deviceId) async {
    await clearData(deviceId);

    final now = DateTime.now();
    double totalEnergy = 0.0;

    for (int i = 0; i < 288; i++) {
      final timestamp = now.subtract(Duration(minutes: (287 - i) * 5));
      final hour = timestamp.hour;
      double power = hour >= 6 && hour < 18 ? 2.0 + (i % 10) * 0.2 : 0.1;
      totalEnergy += power * (5.0 / 60.0);

      if (!_cache.containsKey(deviceId)) {
        _cache[deviceId] = [];
      }

      _cache[deviceId]!.add(EnergyData(
        deviceId: deviceId,
        powerKw: power,
        energyKwh: totalEnergy,
        timestamp: timestamp,
      ));
    }

    await _saveToStorage(deviceId);
    print('EnergyService: Generated ${_cache[deviceId]!.length} test points');
  }
}

// Розширення для фільтрації
extension EnergyDataFilter on List<EnergyData> {
  List<EnergyData> lastHours(int hours) {
    final start = DateTime.now().subtract(Duration(hours: hours));
    return where((data) => data.timestamp.isAfter(start)).toList();
  }

  List<EnergyData> lastDays(int days) {
    final start = DateTime.now().subtract(Duration(days: days));
    return where((data) => data.timestamp.isAfter(start)).toList();
  }

  List<EnergyData> aggregate(Duration interval) {
    if (isEmpty) return [];

    final result = <EnergyData>[];
    final sorted = List<EnergyData>.from(this)
      ..sort((a, b) => a.timestamp.compareTo(b.timestamp));

    DateTime currentInterval = sorted.first.timestamp;
    double sumPower = 0;
    double lastEnergy = 0;
    int count = 0;

    for (final data in sorted) {
      if (data.timestamp.difference(currentInterval) > interval) {
        if (count > 0) {
          result.add(EnergyData(
            deviceId: data.deviceId,
            powerKw: sumPower / count,
            energyKwh: lastEnergy,
            timestamp: currentInterval,
          ));
        }

        currentInterval = data.timestamp;
        sumPower = data.powerKw;
        lastEnergy = data.energyKwh;
        count = 1;
      } else {
        sumPower += data.powerKw;
        lastEnergy = data.energyKwh;
        count++;
      }
    }

    if (count > 0 && sorted.isNotEmpty) {
      result.add(EnergyData(
        deviceId: sorted.last.deviceId,
        powerKw: sumPower / count,
        energyKwh: lastEnergy,
        timestamp: currentInterval,
      ));
    }

    return result;
  }
}
