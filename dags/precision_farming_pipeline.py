"""
AgriTech Precision Platform - Precision Farming Pipeline DAG
IoT-based precision agriculture with crop optimization and yield prediction
"""

import os
import json
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Any

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.models import Variable
from airflow.utils.task_group import TaskGroup

# Import custom modules
import sys
sys.path.append('/opt/airflow/scripts')
from data_collectors.soil_sensor_collector import SoilSensorCollector
from data_collectors.weather_station_collector import WeatherStationCollector
from data_collectors.satellite_imagery_collector import SatelliteImageryCollector
from data_collectors.drone_data_collector import DroneDataCollector
from data_collectors.irrigation_system_collector import IrrigationSystemCollector
from utils.postgresql_client import PostgreSQLClient
from utils.geospatial_processor import GeospatialProcessor
from ml_models.crop_yield_predictor import CropYieldPredictor
from ml_models.irrigation_optimizer import IrrigationOptimizer
from ml_models.pest_disease_detector import PestDiseaseDetector

# Configuration
FARM_LOCATIONS = Variable.get("FARM_LOCATIONS", default_var="40.7128,-74.0060|41.8781,-87.6298", deserialize_json=False).split("|")
POSTGRES_HOST = Variable.get("POSTGRES_HOST", default_var="postgres")
GROWING_SEASON_START = Variable.get("GROWING_SEASON_START", default_var="2024-04-01")
GROWING_SEASON_END = Variable.get("GROWING_SEASON_END", default_var="2024-10-31")

# DAG Configuration
default_args = {
    'owner': 'agritech-team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'catchup': False,
}

dag = DAG(
    'precision_farming_pipeline',
    default_args=default_args,
    description='Precision agriculture data processing and optimization',
    schedule_interval=timedelta(hours=2),  # Run every 2 hours during growing season
    max_active_runs=1,
    tags=['agriculture', 'iot', 'precision-farming', 'geospatial'],
)

def collect_soil_sensor_data(**context) -> Dict[str, Any]:
    """Collect data from soil sensors across farm locations"""
    collector = SoilSensorCollector()
    all_data = {}
    
    for location in FARM_LOCATIONS:
        try:
            lat, lon = location.split(',')
            lat, lon = float(lat), float(lon)
            
            # Get soil sensors within 5km radius
            sensors = collector.get_sensors_in_area(lat, lon, radius_km=5)
            
            location_data = {
                'location': f"{lat},{lon}",
                'timestamp': datetime.now().isoformat(),
                'sensors': [],
                'source': 'soil_sensors'
            }
            
            for sensor in sensors:
                try:
                    # Get latest readings from each sensor
                    sensor_data = collector.get_sensor_readings(
                        sensor['sensor_id'], 
                        hours_back=2
                    )
                    
                    if sensor_data:
                        processed_data = {
                            'sensor_id': sensor['sensor_id'],
                            'location': sensor['location'],
                            'depth_cm': sensor.get('depth_cm', 30),
                            'soil_moisture': sensor_data.get('soil_moisture', 0),
                            'soil_temperature': sensor_data.get('soil_temperature', 0),
                            'ph_level': sensor_data.get('ph_level', 7.0),
                            'nitrogen_ppm': sensor_data.get('nitrogen_ppm', 0),
                            'phosphorus_ppm': sensor_data.get('phosphorus_ppm', 0),
                            'potassium_ppm': sensor_data.get('potassium_ppm', 0),
                            'electrical_conductivity': sensor_data.get('ec', 0),
                            'organic_matter_percent': sensor_data.get('organic_matter', 0),
                            'compaction_level': sensor_data.get('compaction', 0),
                            'timestamp': sensor_data.get('timestamp'),
                            'battery_level': sensor_data.get('battery_level', 100),
                            'signal_strength': sensor_data.get('signal_strength', -50)
                        }
                        
                        location_data['sensors'].append(processed_data)
                        
                except Exception as e:
                    logging.warning(f"Error collecting data from sensor {sensor.get('sensor_id', 'unknown')}: {str(e)}")
                    continue
            
            all_data[f"{lat},{lon}"] = location_data
            logging.info(f"Collected soil sensor data for {lat},{lon}: {len(location_data['sensors'])} sensors")
            
        except Exception as e:
            logging.error(f"Error collecting soil sensor data for {location}: {str(e)}")
            continue
    
    return all_data

def collect_weather_station_data(**context) -> Dict[str, Any]:
    """Collect data from weather stations"""
    collector = WeatherStationCollector()
    all_data = {}
    
    for location in FARM_LOCATIONS:
        try:
            lat, lon = location.split(',')
            lat, lon = float(lat), float(lon)
            
            # Get weather data from nearest stations
            weather_data = collector.get_weather_data(lat, lon, hours_back=2)
            
            # Get agricultural-specific weather metrics
            agri_metrics = collector.get_agricultural_metrics(lat, lon)
            
            location_data = {
                'location': f"{lat},{lon}",
                'timestamp': datetime.now().isoformat(),
                'current_conditions': {
                    'temperature': weather_data.get('temperature', 0),
                    'humidity': weather_data.get('humidity', 0),
                    'wind_speed': weather_data.get('wind_speed', 0),
                    'wind_direction': weather_data.get('wind_direction', 0),
                    'precipitation': weather_data.get('precipitation', 0),
                    'solar_radiation': weather_data.get('solar_radiation', 0),
                    'uv_index': weather_data.get('uv_index', 0),
                    'barometric_pressure': weather_data.get('pressure', 0),
                    'dew_point': weather_data.get('dew_point', 0)
                },
                'agricultural_metrics': {
                    'growing_degree_days': agri_metrics.get('gdd', 0),
                    'evapotranspiration': agri_metrics.get('et', 0),
                    'vapor_pressure_deficit': agri_metrics.get('vpd', 0),
                    'chill_hours': agri_metrics.get('chill_hours', 0),
                    'frost_risk': agri_metrics.get('frost_risk', 'low'),
                    'heat_stress_index': agri_metrics.get('heat_stress', 0)
                },
                'forecast': collector.get_agricultural_forecast(lat, lon, days=7),
                'source': 'weather_stations'
            }
            
            all_data[f"{lat},{lon}"] = location_data
            logging.info(f"Collected weather data for {lat},{lon}")
            
        except Exception as e:
            logging.error(f"Error collecting weather data for {location}: {str(e)}")
            continue
    
    return all_data

def collect_satellite_imagery(**context) -> Dict[str, Any]:
    """Collect and process satellite imagery data"""
    collector = SatelliteImageryCollector()
    all_data = {}
    
    for location in FARM_LOCATIONS:
        try:
            lat, lon = location.split(',')
            lat, lon = float(lat), float(lon)
            
            # Get latest satellite imagery
            imagery_data = collector.get_latest_imagery(
                lat, lon, 
                radius_km=2, 
                days_back=7
            )
            
            if imagery_data:
                # Calculate vegetation indices
                ndvi_data = collector.calculate_ndvi(imagery_data)
                ndwi_data = collector.calculate_ndwi(imagery_data)
                evi_data = collector.calculate_evi(imagery_data)
                
                # Analyze crop health
                crop_health = collector.analyze_crop_health(imagery_data)
                
                # Detect field boundaries
                field_boundaries = collector.detect_field_boundaries(imagery_data)
                
                location_data = {
                    'location': f"{lat},{lon}",
                    'timestamp': datetime.now().isoformat(),
                    'imagery_date': imagery_data.get('acquisition_date'),
                    'satellite': imagery_data.get('satellite', 'unknown'),
                    'cloud_cover_percent': imagery_data.get('cloud_cover', 0),
                    'vegetation_indices': {
                        'ndvi': ndvi_data,
                        'ndwi': ndwi_data,
                        'evi': evi_data
                    },
                    'crop_health_analysis': crop_health,
                    'field_boundaries': field_boundaries,
                    'area_hectares': collector.calculate_field_area(field_boundaries),
                    'source': 'satellite_imagery'
                }
                
                all_data[f"{lat},{lon}"] = location_data
                logging.info(f"Processed satellite imagery for {lat},{lon}")
            
        except Exception as e:
            logging.error(f"Error processing satellite imagery for {location}: {str(e)}")
            continue
    
    return all_data

def collect_drone_data(**context) -> Dict[str, Any]:
    """Collect data from drone surveys"""
    collector = DroneDataCollector()
    all_data = {}
    
    for location in FARM_LOCATIONS:
        try:
            lat, lon = location.split(',')
            lat, lon = float(lat), float(lon)
            
            # Get recent drone flights
            drone_flights = collector.get_recent_flights(lat, lon, days_back=7)
            
            location_data = {
                'location': f"{lat},{lon}",
                'timestamp': datetime.now().isoformat(),
                'flights': [],
                'source': 'drone_surveys'
            }
            
            for flight in drone_flights:
                try:
                    # Process drone imagery
                    flight_data = collector.process_flight_data(flight['flight_id'])
                    
                    if flight_data:
                        processed_flight = {
                            'flight_id': flight['flight_id'],
                            'flight_date': flight['date'],
                            'altitude_m': flight.get('altitude', 100),
                            'area_covered_hectares': flight_data.get('area_covered', 0),
                            'image_count': flight_data.get('image_count', 0),
                            'crop_health_map': flight_data.get('crop_health_map'),
                            'pest_detection': flight_data.get('pest_detection', []),
                            'disease_detection': flight_data.get('disease_detection', []),
                            'weed_mapping': flight_data.get('weed_mapping', []),
                            'plant_count': flight_data.get('plant_count', 0),
                            'canopy_coverage': flight_data.get('canopy_coverage', 0),
                            'growth_stage': flight_data.get('growth_stage', 'unknown')
                        }
                        
                        location_data['flights'].append(processed_flight)
                        
                except Exception as e:
                    logging.warning(f"Error processing drone flight {flight.get('flight_id', 'unknown')}: {str(e)}")
                    continue
            
            all_data[f"{lat},{lon}"] = location_data
            logging.info(f"Processed drone data for {lat},{lon}: {len(location_data['flights'])} flights")
            
        except Exception as e:
            logging.error(f"Error collecting drone data for {location}: {str(e)}")
            continue
    
    return all_data

def collect_irrigation_data(**context) -> Dict[str, Any]:
    """Collect data from irrigation systems"""
    collector = IrrigationSystemCollector()
    all_data = {}
    
    for location in FARM_LOCATIONS:
        try:
            lat, lon = location.split(',')
            lat, lon = float(lat), float(lon)
            
            # Get irrigation systems in area
            irrigation_systems = collector.get_systems_in_area(lat, lon, radius_km=5)
            
            location_data = {
                'location': f"{lat},{lon}",
                'timestamp': datetime.now().isoformat(),
                'systems': [],
                'source': 'irrigation_systems'
            }
            
            for system in irrigation_systems:
                try:
                    # Get system status and recent activity
                    system_data = collector.get_system_data(
                        system['system_id'], 
                        hours_back=2
                    )
                    
                    if system_data:
                        processed_system = {
                            'system_id': system['system_id'],
                            'system_type': system.get('type', 'unknown'),
                            'location': system['location'],
                            'status': system_data.get('status', 'unknown'),
                            'water_flow_rate': system_data.get('flow_rate', 0),
                            'water_pressure': system_data.get('pressure', 0),
                            'total_water_used': system_data.get('total_water', 0),
                            'irrigation_duration': system_data.get('duration_minutes', 0),
                            'last_irrigation': system_data.get('last_irrigation'),
                            'next_scheduled': system_data.get('next_scheduled'),
                            'valve_positions': system_data.get('valve_positions', []),
                            'pump_status': system_data.get('pump_status', 'off'),
                            'water_source': system_data.get('water_source', 'unknown'),
                            'fertilizer_injection': system_data.get('fertilizer_injection', False)
                        }
                        
                        location_data['systems'].append(processed_system)
                        
                except Exception as e:
                    logging.warning(f"Error collecting data from irrigation system {system.get('system_id', 'unknown')}: {str(e)}")
                    continue
            
            all_data[f"{lat},{lon}"] = location_data
            logging.info(f"Collected irrigation data for {lat},{lon}: {len(location_data['systems'])} systems")
            
        except Exception as e:
            logging.error(f"Error collecting irrigation data for {location}: {str(e)}")
            continue
    
    return all_data

def process_geospatial_data(**context) -> Dict[str, Any]:
    """Process and analyze geospatial data"""
    processor = GeospatialProcessor()
    
    # Pull data from previous tasks
    soil_data = context['ti'].xcom_pull(task_ids='collect_soil_sensor_data')
    weather_data = context['ti'].xcom_pull(task_ids='collect_weather_station_data')
    satellite_data = context['ti'].xcom_pull(task_ids='collect_satellite_imagery')
    drone_data = context['ti'].xcom_pull(task_ids='collect_drone_data')
    irrigation_data = context['ti'].xcom_pull(task_ids='collect_irrigation_data')
    
    processed_data = {}
    
    for location in FARM_LOCATIONS:
        try:
            lat, lon = location.split(',')
            location_key = f"{lat},{lon}"
            
            # Combine all data sources for the location
            combined_data = {
                'soil': soil_data.get(location_key, {}),
                'weather': weather_data.get(location_key, {}),
                'satellite': satellite_data.get(location_key, {}),
                'drone': drone_data.get(location_key, {}),
                'irrigation': irrigation_data.get(location_key, {})
            }
            
            # Create spatial analysis
            spatial_analysis = processor.analyze_spatial_data(combined_data)
            
            # Generate field zones based on variability
            management_zones = processor.create_management_zones(combined_data)
            
            # Calculate field statistics
            field_stats = processor.calculate_field_statistics(combined_data)
            
            processed_data[location_key] = {
                'location': location_key,
                'timestamp': datetime.now().isoformat(),
                'spatial_analysis': spatial_analysis,
                'management_zones': management_zones,
                'field_statistics': field_stats,
                'data_quality_score': processor.assess_data_quality(combined_data)
            }
            
            logging.info(f"Processed geospatial data for {location_key}")
            
        except Exception as e:
            logging.error(f"Error processing geospatial data for {location}: {str(e)}")
            continue
    
    return processed_data

def predict_crop_yield(**context) -> Dict[str, Any]:
    """Predict crop yield using ML models"""
    predictor = CropYieldPredictor()
    
    # Pull processed data
    geospatial_data = context['ti'].xcom_pull(task_ids='process_geospatial_data')
    
    yield_predictions = {}
    
    for location_key, data in geospatial_data.items():
        try:
            # Prepare features for yield prediction
            features = predictor.prepare_features(data)
            
            # Make yield prediction
            prediction = predictor.predict_yield(features)
            
            yield_predictions[location_key] = {
                'location': location_key,
                'timestamp': datetime.now().isoformat(),
                'predicted_yield_tons_per_hectare': prediction.get('yield_prediction', 0),
                'confidence_interval': prediction.get('confidence_interval', [0, 0]),
                'yield_quality_score': prediction.get('quality_score', 0),
                'harvest_date_prediction': prediction.get('harvest_date'),
                'risk_factors': prediction.get('risk_factors', []),
                'recommendations': prediction.get('recommendations', [])
            }
            
            logging.info(f"Generated yield prediction for {location_key}")
            
        except Exception as e:
            logging.error(f"Error predicting yield for {location_key}: {str(e)}")
            continue
    
    return yield_predictions

def optimize_irrigation(**context) -> Dict[str, Any]:
    """Optimize irrigation schedules and water usage"""
    optimizer = IrrigationOptimizer()
    
    # Pull data from previous tasks
    geospatial_data = context['ti'].xcom_pull(task_ids='process_geospatial_data')
    yield_predictions = context['ti'].xcom_pull(task_ids='predict_crop_yield')
    
    irrigation_plans = {}
    
    for location_key, data in geospatial_data.items():
        try:
            # Get yield prediction for this location
            yield_data = yield_predictions.get(location_key, {})
            
            # Optimize irrigation schedule
            optimization = optimizer.optimize_irrigation_schedule(data, yield_data)
            
            irrigation_plans[location_key] = {
                'location': location_key,
                'timestamp': datetime.now().isoformat(),
                'irrigation_schedule': optimization.get('schedule', []),
                'total_water_needed_liters': optimization.get('total_water', 0),
                'water_savings_percent': optimization.get('water_savings', 0),
                'irrigation_zones': optimization.get('zones', []),
                'optimal_timing': optimization.get('optimal_timing', []),
                'fertilizer_recommendations': optimization.get('fertilizer', []),
                'cost_analysis': optimization.get('cost_analysis', {}),
                'environmental_impact': optimization.get('environmental_impact', {})
            }
            
            logging.info(f"Generated irrigation optimization for {location_key}")
            
        except Exception as e:
            logging.error(f"Error optimizing irrigation for {location_key}: {str(e)}")
            continue
    
    return irrigation_plans

def detect_pests_diseases(**context) -> Dict[str, Any]:
    """Detect pests and diseases using ML models"""
    detector = PestDiseaseDetector()
    
    # Pull data from previous tasks
    geospatial_data = context['ti'].xcom_pull(task_ids='process_geospatial_data')
    
    detection_results = {}
    
    for location_key, data in geospatial_data.items():
        try:
            # Analyze for pest and disease indicators
            detection = detector.analyze_field_health(data)
            
            detection_results[location_key] = {
                'location': location_key,
                'timestamp': datetime.now().isoformat(),
                'pest_detections': detection.get('pests', []),
                'disease_detections': detection.get('diseases', []),
                'overall_health_score': detection.get('health_score', 100),
                'risk_level': detection.get('risk_level', 'low'),
                'treatment_recommendations': detection.get('treatments', []),
                'monitoring_recommendations': detection.get('monitoring', []),
                'economic_impact': detection.get('economic_impact', {}),
                'prevention_strategies': detection.get('prevention', [])
            }
            
            logging.info(f"Completed pest/disease detection for {location_key}")
            
        except Exception as e:
            logging.error(f"Error detecting pests/diseases for {location_key}: {str(e)}")
            continue
    
    return detection_results

def store_to_postgresql(**context) -> None:
    """Store all processed data to PostgreSQL with PostGIS"""
    db_client = PostgreSQLClient(POSTGRES_HOST)
    
    # Pull data from all previous tasks
    soil_data = context['ti'].xcom_pull(task_ids='collect_soil_sensor_data')
    weather_data = context['ti'].xcom_pull(task_ids='collect_weather_station_data')
    satellite_data = context['ti'].xcom_pull(task_ids='collect_satellite_imagery')
    drone_data = context['ti'].xcom_pull(task_ids='collect_drone_data')
    irrigation_data = context['ti'].xcom_pull(task_ids='collect_irrigation_data')
    geospatial_data = context['ti'].xcom_pull(task_ids='process_geospatial_data')
    yield_predictions = context['ti'].xcom_pull(task_ids='predict_crop_yield')
    irrigation_plans = context['ti'].xcom_pull(task_ids='optimize_irrigation')
    pest_disease_data = context['ti'].xcom_pull(task_ids='detect_pests_diseases')
    
    try:
        # Store sensor data
        if soil_data:
            db_client.insert_soil_sensor_data(soil_data)
            logging.info("Stored soil sensor data to PostgreSQL")
        
        # Store weather data
        if weather_data:
            db_client.insert_weather_data(weather_data)
            logging.info("Stored weather data to PostgreSQL")
        
        # Store satellite imagery analysis
        if satellite_data:
            db_client.insert_satellite_analysis(satellite_data)
            logging.info("Stored satellite analysis to PostgreSQL")
        
        # Store drone survey data
        if drone_data:
            db_client.insert_drone_survey_data(drone_data)
            logging.info("Stored drone survey data to PostgreSQL")
        
        # Store irrigation data
        if irrigation_data:
            db_client.insert_irrigation_data(irrigation_data)
            logging.info("Stored irrigation data to PostgreSQL")
        
        # Store geospatial analysis
        if geospatial_data:
            db_client.insert_geospatial_analysis(geospatial_data)
            logging.info("Stored geospatial analysis to PostgreSQL")
        
        # Store yield predictions
        if yield_predictions:
            db_client.insert_yield_predictions(yield_predictions)
            logging.info("Stored yield predictions to PostgreSQL")
        
        # Store irrigation optimization plans
        if irrigation_plans:
            db_client.insert_irrigation_plans(irrigation_plans)
            logging.info("Stored irrigation plans to PostgreSQL")
        
        # Store pest/disease detection results
        if pest_disease_data:
            db_client.insert_pest_disease_data(pest_disease_data)
            logging.info("Stored pest/disease data to PostgreSQL")
            
    except Exception as e:
        logging.error(f"Error storing data to PostgreSQL: {str(e)}")
        raise

# Task definitions
with TaskGroup("data_collection", dag=dag) as collection_group:
    
    collect_soil = PythonOperator(
        task_id='collect_soil_sensor_data',
        python_callable=collect_soil_sensor_data,
        pool='iot_pool',
    )
    
    collect_weather = PythonOperator(
        task_id='collect_weather_station_data',
        python_callable=collect_weather_station_data,
        pool='api_pool',
    )
    
    collect_satellite = PythonOperator(
        task_id='collect_satellite_imagery',
        python_callable=collect_satellite_imagery,
        pool='satellite_pool',
    )
    
    collect_drone = PythonOperator(
        task_id='collect_drone_data',
        python_callable=collect_drone_data,
        pool='drone_pool',
    )
    
    collect_irrigation = PythonOperator(
        task_id='collect_irrigation_data',
        python_callable=collect_irrigation_data,
        pool='iot_pool',
    )

process_geospatial = PythonOperator(
    task_id='process_geospatial_data',
    python_callable=process_geospatial_data,
    dag=dag,
)

with TaskGroup("ml_analytics", dag=dag) as analytics_group:
    
    predict_yield = PythonOperator(
        task_id='predict_crop_yield',
        python_callable=predict_crop_yield,
        pool='ml_pool',
    )
    
    optimize_irrigation_task = PythonOperator(
        task_id='optimize_irrigation',
        python_callable=optimize_irrigation,
        pool='ml_pool',
    )
    
    detect_pests = PythonOperator(
        task_id='detect_pests_diseases',
        python_callable=detect_pests_diseases,
        pool='ml_pool',
    )

store_data = PythonOperator(
    task_id='store_to_postgresql',
    python_callable=store_to_postgresql,
    dag=dag,
)

# Generate reports
generate_reports = BashOperator(
    task_id='generate_precision_farming_reports',
    bash_command='''
    cd /opt/airflow/scripts/reporting && python generate_farm_reports.py \
        --date {{ ds }} \
        --output-path /opt/airflow/reports/precision_farming/
    ''',
    dag=dag,
)

# Task dependencies
collection_group >> process_geospatial >> analytics_group >> store_data >> generate_reports