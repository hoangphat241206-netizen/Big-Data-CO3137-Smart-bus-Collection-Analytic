-- ====================================================================
-- SMART BUS ANALYTICS - POSTGRESQL INITIALIZATION SCHEMA
-- Tối ưu cho môi trường sinh viên: Sử dụng kiểu dữ liệu chuẩn, FLOAT
-- Tuyệt đối không dùng PostGIS geometry để tiết kiệm RAM và CPU
-- ====================================================================

-- 1. BẢNG DANH MỤC TUYẾN XE BUÝT (dim_routes)
CREATE TABLE IF NOT EXISTS dim_routes (
    route_id INT PRIMARY KEY,
    route_no VARCHAR(20) NOT NULL,
    route_name TEXT
);

-- 2. BẢNG BIẾN THỂ LƯỢT ĐI / LƯỢT VỀ (dim_route_vars)
CREATE TABLE IF NOT EXISTS dim_route_vars (
    route_id INT NOT NULL,
    route_var_id INT NOT NULL,
    route_var_name TEXT,
    route_var_short_name VARCHAR(150),
    route_no VARCHAR(20),
    start_stop TEXT,
    end_stop TEXT,
    distance FLOAT,
    outbound BOOLEAN,
    running_time FLOAT,
    PRIMARY KEY (route_id, route_var_id)
);

-- 3. BẢNG TRẠM DỪNG XE BUÝT (dim_stops)
CREATE TABLE IF NOT EXISTS dim_stops (
    stop_id INT NOT NULL,
    code VARCHAR(50),
    name TEXT,
    stop_type VARCHAR(100),
    zone VARCHAR(100),
    ward VARCHAR(100),
    address_no TEXT,
    street TEXT,
    support_disability VARCHAR(50),
    status VARCHAR(100),
    lng FLOAT NOT NULL,
    lat FLOAT NOT NULL,
    search TEXT,
    routes TEXT,
    route_id INT NOT NULL,
    route_no VARCHAR(20),
    route_var_id INT NOT NULL,
    stop_order INT NOT NULL,
    PRIMARY KEY (route_id, route_var_id, stop_order, stop_id)
);

-- 4. BẢNG TỌA ĐỘ LỘ TRÌNH TUYẾN (dim_paths)
CREATE TABLE IF NOT EXISTS dim_paths (
    route_id INT NOT NULL,
    route_no VARCHAR(20),
    route_var_id INT NOT NULL,
    point_order INT NOT NULL,
    lat FLOAT NOT NULL,
    lng FLOAT NOT NULL,
    PRIMARY KEY (route_id, route_var_id, point_order)
);

-- 5. BẢNG VỊ TRÍ & TRẠNG THÁI XE REAL-TIME (live_bus_status)
-- Lưu bản ghi GPS mới nhất của từng xe phục vụ hiển thị Web GIS Dashboard
CREATE TABLE IF NOT EXISTS live_bus_status (
    vehicle_id VARCHAR(20) PRIMARY KEY,
    trip_id VARCHAR(100),
    route_id INT,
    route_no VARCHAR(20),
    route_var_id INT,
    latitude FLOAT NOT NULL,
    longitude FLOAT NOT NULL,
    speed_kmh FLOAT DEFAULT 0.0,
    heading FLOAT DEFAULT 0.0,
    status VARCHAR(20) DEFAULT 'MOVING',
    stop_id INT DEFAULT -1,
    passengers_boarding INT DEFAULT 0,
    passengers_alighting INT DEFAULT 0,
    passenger_load INT DEFAULT 0,
    timestamp TIMESTAMP NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 6. BẢNG KẾT QUẢ DỰ BÁO AI (stop_predictions)
-- Lưu ETA và lượng khách dự báo tại các trạm để Dashboard tra cứu
CREATE TABLE IF NOT EXISTS stop_predictions (
    id SERIAL PRIMARY KEY,
    stop_id INT NOT NULL,
    route_id INT,
    route_no VARCHAR(20),
    next_bus_eta_seconds FLOAT,
    predicted_boarding FLOAT,
    predicted_alighting FLOAT,
    predicted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ====================================================================
-- TẠO CHỈ MỤC (INDEXES) ĐỂ TĂNG TỐC ĐỘ TRUY VẤN
-- ====================================================================
CREATE INDEX IF NOT EXISTS idx_dim_route_vars_route ON dim_route_vars(route_id);
CREATE INDEX IF NOT EXISTS idx_dim_stops_lookup ON dim_stops(route_id, route_var_id);
CREATE INDEX IF NOT EXISTS idx_dim_stops_stop_id ON dim_stops(stop_id);
CREATE INDEX IF NOT EXISTS idx_dim_paths_route ON dim_paths(route_id, route_var_id);
CREATE INDEX IF NOT EXISTS idx_live_bus_route ON live_bus_status(route_id, route_var_id);
CREATE INDEX IF NOT EXISTS idx_live_bus_status ON live_bus_status(status);
CREATE INDEX IF NOT EXISTS idx_stop_predictions_stop ON stop_predictions(stop_id, route_id);
