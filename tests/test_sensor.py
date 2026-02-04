import sys
from unittest.mock import MagicMock, patch
import unittest

# Mock modules before importing the sensor module
sys.modules['machine'] = MagicMock()
sys.modules['network'] = MagicMock()
sys.modules['dht'] = MagicMock()
sys.modules['ubinascii'] = MagicMock()
sys.modules['umqtt'] = MagicMock()
sys.modules['umqtt.robust'] = MagicMock()

# Setup specific mocks
mock_pin = sys.modules['machine'].Pin
mock_wlan = sys.modules['network'].WLAN
mock_dht22 = sys.modules['dht'].DHT22
mock_mqtt_client = sys.modules['umqtt.robust'].MQTTClient

# Mock ubinascii.hexlify to return bytes
sys.modules['ubinascii'].hexlify.return_value = b'aabbccddeeff'

# Import the module under test
import iot_sensor_temp_hum_thresholded as sensor_module
import config.config as cfg

class TestSensor(unittest.TestCase):
    def setUp(self):
        # Reset mocks
        mock_pin.reset_mock()
        mock_wlan.reset_mock()
        mock_dht22.reset_mock()
        mock_mqtt_client.reset_mock()

        # Setup common behavior
        self.wifi_instance = MagicMock()
        mock_wlan.return_value = self.wifi_instance
        self.wifi_instance.config.return_value = b'\x00\x00\x00\x00\x00\x00'

        self.dht_instance = MagicMock()
        mock_dht22.return_value = self.dht_instance
        self.dht_instance.temperature.return_value = 25.0
        self.dht_instance.humidity.return_value = 50.0

        self.mqtt_instance = MagicMock()
        mock_mqtt_client.return_value = self.mqtt_instance

    def test_reconnect_and_publish_cycle(self):
        """
        Test that verifies behavior when WiFi is disconnected at start of loop.

        Expected sequence:
        1. read_sensors()
        2. should_publish() -> True (initially)
        3. isconnected() -> False
        4. connect_to_wifi() -> calls connect, loops until connected
        5. AFTER connect: should proceed to publish.
        """
        sensor = sensor_module.IoTTempHumSensorThresholded()

        # Scenario:
        # Loop 1:
        # - read_sensors
        # - should_publish -> True
        # - isconnected -> False
        # - connect_to_wifi
        #   - active(True)
        #   - connect()
        #   - loop: isconnected -> False
        #   - loop: isconnected -> True
        # - (Back in run)
        # - Existing BUG: 'else' block skipped. Publish NOT called.
        # - Fixed Code: Check isconnected -> True. Publish CALLED.

        # isconnected side effects:
        # 1. run check: False
        # 2. connect_to_wifi loop check 1: False
        # 3. connect_to_wifi loop check 2: True
        # 4. run check (in fixed code): True

        self.wifi_instance.isconnected.side_effect = [False, False, True, True]

        # We use side_effect on time.sleep to control the loop execution.
        # sleep calls:
        # 1. Inside connect_to_wifi (after isconnected returns False)
        # 2. End of run loop -> Raise StopIteration to exit test

        # patch sleep in the sensor module, not time.sleep
        with patch('iot_sensor_temp_hum_thresholded.sleep', side_effect=[None, StopIteration]) as mock_sleep:
            try:
                sensor.run()
            except StopIteration:
                pass

            # Verify connect was called
            self.wifi_instance.connect.assert_called()

            # Verify publish was called
            # In the buggy version, this should NOT be called because of the 'else' block structure.
            if not self.mqtt_instance.publish.called:
                print("\n[TEST INFO] Publish was NOT called as expected in the buggy version.")
            else:
                print("\n[TEST INFO] Publish WAS called.")

            self.mqtt_instance.publish.assert_called_with(cfg.SENSOR_TOPIC, unittest.mock.ANY)

            # Verify disconnect was called
            # In the buggy version, disconnect is never called.
            self.mqtt_instance.disconnect.assert_called()

if __name__ == '__main__':
    unittest.main()
