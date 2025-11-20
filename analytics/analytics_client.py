#!/usr/bin/env python3
"""
ksqlDB Analytics Client
Provides a Python interface to run analytics queries on Kafka topics
"""

import requests
import json
import sys
from typing import Optional, Dict, Any

KSQLDB_SERVER = "http://localhost:8088"


class KsqlDBAnalytics:
    def __init__(self, server_url: str = KSQLDB_SERVER):
        self.server_url = server_url
        self.session = requests.Session()
    
    def execute_query(self, query: str) -> Dict[Any, Any]:
        """Execute a ksqlDB query"""
        url = f"{self.server_url}/ksql"
        headers = {
            "Content-Type": "application/vnd.ksql.v1+json; charset=utf-8"
        }
        payload = {
            "ksql": query,
            "streamsProperties": {}
        }
        
        try:
            response = self.session.post(url, headers=headers, json=payload)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            print(f"Error executing query: {e}")
            if hasattr(e, 'response') and e.response is not None:
                print(f"Response: {e.response.text}")
            return {}
    
    def create_stream(self, stream_name: str, topic: str, fields: Dict[str, str]) -> bool:
        """Create a ksqlDB stream from a Kafka topic"""
        fields_str = ", ".join([f"{name} {type_}" for name, type_ in fields.items()])
        query = f"""
        CREATE STREAM IF NOT EXISTS {stream_name} ({fields_str})
        WITH (
            KAFKA_TOPIC='{topic}',
            VALUE_FORMAT='AVRO',
            KEY_FORMAT='KAFKA'
        );
        """
        result = self.execute_query(query)
        return len(result.get('error', [])) == 0
    
    def initialize_streams(self) -> bool:
        """Initialize/create all streams if they don't exist"""
        print("🔧 Initializing streams...")
        
        streams = [
            {
                "name": "driver_locations_stream",
                "topic": "driver-locations",
                "fields": "driver_id VARCHAR, latitude DOUBLE, longitude DOUBLE, status VARCHAR"
            },
            {
                "name": "ride_requests_stream",
                "topic": "ride-requests",
                "fields": "ride_id VARCHAR, rider_id VARCHAR, latitude DOUBLE, longitude DOUBLE, destination_latitude DOUBLE, destination_longitude DOUBLE, type VARCHAR"
            },
            {
                "name": "ride_matches_stream",
                "topic": "ride-matches",
                "fields": "match_id VARCHAR, ride_id VARCHAR, rider_id VARCHAR, driver_id VARCHAR, estimated_arrival_time DOUBLE"
            }
        ]
        
        success = True
        for stream in streams:
            query = f"""
            CREATE STREAM IF NOT EXISTS {stream['name']} ({stream['fields']})
            WITH (
                KAFKA_TOPIC='{stream['topic']}',
                VALUE_FORMAT='AVRO',
                KEY_FORMAT='KAFKA'
            );
            """
            result = self.execute_query(query)
            if 'error' in result and result['error']:
                print(f"⚠️  Warning creating {stream['name']}: {result.get('message', 'Unknown error')}")
                success = False
        
        if success:
            print("✅ Streams initialized!")
        return success
    
    def get_available_drivers(self, limit: int = 10) -> None:
        """Get list of available drivers"""
        query = f"""
        SELECT driver_id, LATEST_BY_OFFSET(latitude) AS latitude, 
               LATEST_BY_OFFSET(longitude) AS longitude
        FROM driver_locations_stream
        WHERE status = 'Available'
        GROUP BY driver_id
        EMIT CHANGES
        LIMIT {limit};
        """
        result = self.execute_query(query)
        self._print_result(result, "Available Drivers")
    
    def count_available_drivers(self) -> None:
        """Count available drivers"""
        query = """
        SELECT COUNT(*) AS available_count
        FROM driver_locations_stream
        WHERE status = 'Available'
        GROUP BY status
        EMIT CHANGES
        LIMIT 1;
        """
        result = self.execute_query(query)
        self._print_result(result, "Available Drivers Count")
    
    def get_ride_requests_per_minute(self, limit: int = 5) -> None:
        """Get ride requests per minute"""
        query = f"""
        SELECT TIMESTAMPTOSTRING(WINDOWSTART, 'yyyy-MM-dd HH:mm:ss') AS window_start,
               COUNT(*) AS request_count
        FROM ride_requests_stream
        WINDOW TUMBLING (SIZE 60 SECONDS)
        GROUP BY WINDOWSTART
        EMIT CHANGES
        LIMIT {limit};
        """
        result = self.execute_query(query)
        self._print_result(result, "Ride Requests Per Minute")
    
    def get_ride_requests_by_type(self) -> None:
        """Get ride requests grouped by type"""
        query = """
        SELECT type, COUNT(*) AS request_count
        FROM ride_requests_stream
        GROUP BY type
        EMIT CHANGES
        LIMIT 10;
        """
        result = self.execute_query(query)
        self._print_result(result, "Ride Requests By Type")
    
    def get_matches_per_minute(self, limit: int = 5) -> None:
        """Get successful matches per minute"""
        query = f"""
        SELECT TIMESTAMPTOSTRING(WINDOWSTART, 'yyyy-MM-dd HH:mm:ss') AS window_start,
               COUNT(*) AS match_count
        FROM ride_matches_stream
        WINDOW TUMBLING (SIZE 60 SECONDS)
        GROUP BY WINDOWSTART
        EMIT CHANGES
        LIMIT {limit};
        """
        result = self.execute_query(query)
        self._print_result(result, "Matches Per Minute")
    
    def get_busy_drivers(self, limit: int = 10) -> None:
        """Get list of busy drivers"""
        query = f"""
        SELECT driver_id, LATEST_BY_OFFSET(latitude) AS latitude,
               LATEST_BY_OFFSET(longitude) AS longitude
        FROM driver_locations_stream
        WHERE status = 'Busy'
        GROUP BY driver_id
        EMIT CHANGES
        LIMIT {limit};
        """
        result = self.execute_query(query)
        self._print_result(result, "Busy Drivers")
    
    def get_avg_arrival_time(self) -> None:
        """Get average estimated arrival time"""
        query = """
        SELECT AVG(estimated_arrival_time) AS avg_arrival_time_minutes,
               COUNT(*) AS total_matches
        FROM ride_matches_stream
        EMIT CHANGES
        LIMIT 1;
        """
        result = self.execute_query(query)
        self._print_result(result, "Average Arrival Time")
    
    def _print_result(self, result: Dict[Any, Any], title: str) -> None:
        """Print query result in a readable format"""
        print(f"\n{'='*60}")
        print(f"{title}")
        print(f"{'='*60}")
        
        if 'error' in result and result['error']:
            print(f"Error: {result['error']}")
            return
        
        if 'data' in result:
            for item in result['data']:
                print(json.dumps(item, indent=2))
        else:
            print(json.dumps(result, indent=2))
        print()


def main():
    """Interactive CLI"""
    client = KsqlDBAnalytics()
    
    # Check if ksqlDB is running
    try:
        response = requests.get(f"{KSQLDB_SERVER}/info", timeout=2)
        if response.status_code != 200:
            print(f"❌ ksqlDB server is not responding at {KSQLDB_SERVER}")
            print("Please start Kafka infrastructure first: ./start.sh")
            sys.exit(1)
    except requests.exceptions.RequestException:
        print(f"❌ Cannot connect to ksqlDB server at {KSQLDB_SERVER}")
        print("Please start Kafka infrastructure first: ./start.sh")
        sys.exit(1)
    
    print("📊 ksqlDB Analytics Client")
    print("=" * 60)
    
    # Initialize streams first
    client.initialize_streams()
    print()
    
    if len(sys.argv) > 1:
        # Non-interactive mode
        query = " ".join(sys.argv[1:])
        result = client.execute_query(query)
        client._print_result(result, "Query Result")
    else:
        # Interactive mode
        while True:
            print("\nAvailable Analytics:")
            print("1. Initialize/Create all streams")
            print("2. Count available drivers")
            print("3. List available drivers")
            print("4. Ride requests per minute")
            print("5. Ride requests by type")
            print("6. Matches per minute")
            print("7. Busy drivers")
            print("8. Average arrival time")
            print("9. Custom SQL query")
            print("0. Exit")
            
            choice = input("\nSelect option (0-9): ").strip()
            
            if choice == "0":
                print("Exiting...")
                break
            elif choice == "1":
                client.initialize_streams()
            elif choice == "2":
                client.count_available_drivers()
            elif choice == "3":
                limit = input("Limit (default 10): ").strip() or "10"
                client.get_available_drivers(int(limit))
            elif choice == "4":
                limit = input("Limit (default 5): ").strip() or "5"
                client.get_ride_requests_per_minute(int(limit))
            elif choice == "5":
                client.get_ride_requests_by_type()
            elif choice == "6":
                limit = input("Limit (default 5): ").strip() or "5"
                client.get_matches_per_minute(int(limit))
            elif choice == "7":
                limit = input("Limit (default 10): ").strip() or "10"
                client.get_busy_drivers(int(limit))
            elif choice == "8":
                client.get_avg_arrival_time()
            elif choice == "9":
                query = input("Enter SQL query: ").strip()
                if query:
                    result = client.execute_query(query)
                    client._print_result(result, "Query Result")
            else:
                print("Invalid choice. Please try again.")


if __name__ == "__main__":
    main()

