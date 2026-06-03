-- 货代系统数据库初始化脚本
-- 创建数据库
CREATE DATABASE IF NOT EXISTS freight_forwarder DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE freight_forwarder;

-- 1. 客户信息表
CREATE TABLE customer (
    id BIGINT PRIMARY KEY AUTO_INCREMENT COMMENT '主键ID',
    customer_code VARCHAR(50) NOT NULL UNIQUE COMMENT '客户编码',
    customer_name VARCHAR(200) NOT NULL COMMENT '客户名称',
    customer_type TINYINT NOT NULL DEFAULT 1 COMMENT '客户类型：1-货主，2-同行，3-车队',
    contact_person VARCHAR(100) COMMENT '联系人',
    contact_phone VARCHAR(50) COMMENT '联系电话',
    contact_email VARCHAR(100) COMMENT '联系邮箱',
    address TEXT COMMENT '地址',
    credit_limit DECIMAL(15,2) DEFAULT 0.00 COMMENT '信用额度',
    payment_terms INT DEFAULT 30 COMMENT '付款条件(天数)',
    status TINYINT NOT NULL DEFAULT 1 COMMENT '状态：1-启用，0-禁用',
    remark TEXT COMMENT '备注',
    create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    create_by VARCHAR(50) COMMENT '创建人',
    update_by VARCHAR(50) COMMENT '更新人'
) COMMENT '客户信息表';

-- 2. 港口信息表
CREATE TABLE port (
    id BIGINT PRIMARY KEY AUTO_INCREMENT COMMENT '主键ID',
    port_code VARCHAR(20) NOT NULL UNIQUE COMMENT '港口代码',
    port_name VARCHAR(200) NOT NULL COMMENT '港口名称',
    port_name_en VARCHAR(200) COMMENT '港口英文名称',
    country_code VARCHAR(10) NOT NULL COMMENT '国家代码',
    country_name VARCHAR(100) NOT NULL COMMENT '国家名称',
    city VARCHAR(100) COMMENT '城市',
    port_type TINYINT NOT NULL DEFAULT 1 COMMENT '港口类型：1-海港，2-内河港，3-空港',
    latitude DECIMAL(10,7) COMMENT '纬度',
    longitude DECIMAL(10,7) COMMENT '经度',
    time_zone VARCHAR(10) COMMENT '时区',
    status TINYINT NOT NULL DEFAULT 1 COMMENT '状态：1-启用，0-禁用',
    create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间'
) COMMENT '港口信息表';

-- 3. 承运商信息表
CREATE TABLE carrier (
    id BIGINT PRIMARY KEY AUTO_INCREMENT COMMENT '主键ID',
    carrier_code VARCHAR(20) NOT NULL UNIQUE COMMENT '承运商代码',
    carrier_name VARCHAR(200) NOT NULL COMMENT '承运商名称',
    carrier_name_en VARCHAR(200) COMMENT '承运商英文名称',
    carrier_type TINYINT NOT NULL DEFAULT 1 COMMENT '承运商类型：1-船公司，2-航空公司，3-陆运公司',
    contact_person VARCHAR(100) COMMENT '联系人',
    contact_phone VARCHAR(50) COMMENT '联系电话',
    contact_email VARCHAR(100) COMMENT '联系邮箱',
    website VARCHAR(200) COMMENT '官网地址',
    api_endpoint VARCHAR(500) COMMENT 'API接口地址',
    api_key VARCHAR(200) COMMENT 'API密钥',
    status TINYINT NOT NULL DEFAULT 1 COMMENT '状态：1-启用，0-禁用',
    create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间'
) COMMENT '承运商信息表';

-- 4. 船期表
CREATE TABLE sailing_schedule (
    id BIGINT PRIMARY KEY AUTO_INCREMENT COMMENT '主键ID',
    voyage_no VARCHAR(50) NOT NULL COMMENT '航次号',
    vessel_name VARCHAR(200) NOT NULL COMMENT '船名',
    carrier_id BIGINT NOT NULL COMMENT '承运商ID',
    origin_port_id BIGINT NOT NULL COMMENT '起运港ID',
    destination_port_id BIGINT NOT NULL COMMENT '目的港ID',
    etd DATETIME COMMENT '预计开船时间',
    eta DATETIME COMMENT '预计到港时间',
    atd DATETIME COMMENT '实际开船时间',
    ata DATETIME COMMENT '实际到港时间',
    transit_time INT COMMENT '航行时间(天)',
    cutoff_time DATETIME COMMENT '截港时间',
    sailing_frequency VARCHAR(20) COMMENT '班期频率',
    service_name VARCHAR(100) COMMENT '航线名称',
    status TINYINT NOT NULL DEFAULT 1 COMMENT '状态：1-正常，2-延误，3-取消',
    remark TEXT COMMENT '备注',
    create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    FOREIGN KEY (carrier_id) REFERENCES carrier(id),
    FOREIGN KEY (origin_port_id) REFERENCES port(id),
    FOREIGN KEY (destination_port_id) REFERENCES port(id),
    INDEX idx_voyage_carrier (voyage_no, carrier_id),
    INDEX idx_ports_date (origin_port_id, destination_port_id, etd)
) COMMENT '船期表';

-- 5. 订单主表
CREATE TABLE booking_order (
    id BIGINT PRIMARY KEY AUTO_INCREMENT COMMENT '主键ID',
    order_no VARCHAR(50) NOT NULL UNIQUE COMMENT '订单号',
    customer_id BIGINT NOT NULL COMMENT '客户ID',
    sailing_schedule_id BIGINT COMMENT '船期ID',
    order_type TINYINT NOT NULL DEFAULT 1 COMMENT '订单类型：1-整箱，2-拼箱，3-散货',
    trade_type TINYINT NOT NULL DEFAULT 1 COMMENT '贸易类型：1-出口，2-进口，3-内贸',
    shipper_name VARCHAR(200) COMMENT '发货人',
    shipper_address TEXT COMMENT '发货人地址',
    consignee_name VARCHAR(200) COMMENT '收货人',
    consignee_address TEXT COMMENT '收货人地址',
    notify_party VARCHAR(200) COMMENT '通知方',
    commodity VARCHAR(500) COMMENT '货物描述',
    total_volume DECIMAL(10,3) COMMENT '总体积(CBM)',
    total_weight DECIMAL(10,3) COMMENT '总重量(KG)',
    total_packages INT COMMENT '总件数',
    package_type VARCHAR(50) COMMENT '包装类型',
    incoterms VARCHAR(10) COMMENT '贸易条款',
    place_of_receipt VARCHAR(200) COMMENT '收货地',
    port_of_loading VARCHAR(200) COMMENT '装货港',
    port_of_discharge VARCHAR(200) COMMENT '卸货港',
    place_of_delivery VARCHAR(200) COMMENT '交货地',
    booking_date DATETIME NOT NULL COMMENT '订舱日期',
    required_etd DATETIME COMMENT '要求开船日期',
    required_eta DATETIME COMMENT '要求到港日期',
    order_status TINYINT NOT NULL DEFAULT 1 COMMENT '订单状态：1-待确认，2-已确认，3-已配载，4-已开船，5-已到港，6-已提货，7-已完成，8-已取消',
    sales_person VARCHAR(100) COMMENT '销售人员',
    operation_person VARCHAR(100) COMMENT '操作人员',
    total_amount DECIMAL(15,2) DEFAULT 0.00 COMMENT '总金额',
    currency VARCHAR(10) DEFAULT 'USD' COMMENT '币种',
    remark TEXT COMMENT '备注',
    create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    create_by VARCHAR(50) COMMENT '创建人',
    update_by VARCHAR(50) COMMENT '更新人',
    FOREIGN KEY (customer_id) REFERENCES customer(id),
    FOREIGN KEY (sailing_schedule_id) REFERENCES sailing_schedule(id),
    INDEX idx_order_no (order_no),
    INDEX idx_customer_date (customer_id, booking_date),
    INDEX idx_status_date (order_status, booking_date)
) COMMENT '订单主表';

-- 6. 集装箱信息表
CREATE TABLE container (
    id BIGINT PRIMARY KEY AUTO_INCREMENT COMMENT '主键ID',
    booking_order_id BIGINT NOT NULL COMMENT '订单ID',
    container_no VARCHAR(50) COMMENT '箱号',
    container_type VARCHAR(20) NOT NULL COMMENT '箱型：20GP,40GP,40HQ等',
    container_size INT NOT NULL COMMENT '箱尺寸：20,40',
    seal_no VARCHAR(50) COMMENT '封条号',
    tare_weight DECIMAL(8,2) COMMENT '皮重(KG)',
    max_weight DECIMAL(8,2) COMMENT '最大载重(KG)',
    cargo_weight DECIMAL(10,3) COMMENT '货重(KG)',
    cargo_volume DECIMAL(10,3) COMMENT '货物体积(CBM)',
    container_status TINYINT NOT NULL DEFAULT 1 COMMENT '箱状态：1-空箱，2-重箱，3-已装船，4-已卸船，5-已提箱',
    pickup_date DATETIME COMMENT '提箱日期',
    return_date DATETIME COMMENT '还箱日期',
    stuffing_date DATETIME COMMENT '装箱日期',
    gate_in_date DATETIME COMMENT '进港日期',
    gate_out_date DATETIME COMMENT '出港日期',
    loading_date DATETIME COMMENT '装船日期',
    discharge_date DATETIME COMMENT '卸船日期',
    current_location VARCHAR(200) COMMENT '当前位置',
    temperature_setting VARCHAR(50) COMMENT '温度设置(冷藏箱)',
    special_requirements TEXT COMMENT '特殊要求',
    remark TEXT COMMENT '备注',
    create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    FOREIGN KEY (booking_order_id) REFERENCES booking_order(id),
    INDEX idx_container_no (container_no),
    INDEX idx_order_container (booking_order_id, container_type)
) COMMENT '集装箱信息表';

-- 7. 费用明细表
CREATE TABLE fee_detail (
    id BIGINT PRIMARY KEY AUTO_INCREMENT COMMENT '主键ID',
    booking_order_id BIGINT NOT NULL COMMENT '订单ID',
    fee_code VARCHAR(50) NOT NULL COMMENT '费用代码',
    fee_name VARCHAR(200) NOT NULL COMMENT '费用名称',
    fee_type TINYINT NOT NULL COMMENT '费用类型：1-应收，2-应付',
    charge_basis TINYINT NOT NULL DEFAULT 1 COMMENT '计费基础：1-票，2-箱，3-重量，4-体积',
    unit_price DECIMAL(12,4) DEFAULT 0.0000 COMMENT '单价',
    quantity DECIMAL(10,3) DEFAULT 1.000 COMMENT '数量',
    amount DECIMAL(15,2) NOT NULL DEFAULT 0.00 COMMENT '金额',
    currency VARCHAR(10) NOT NULL DEFAULT 'USD' COMMENT '币种',
    exchange_rate DECIMAL(12,6) DEFAULT 1.000000 COMMENT '汇率',
    local_amount DECIMAL(15,2) COMMENT '本币金额',
    tax_rate DECIMAL(5,4) DEFAULT 0.0000 COMMENT '税率',
    tax_amount DECIMAL(15,2) DEFAULT 0.00 COMMENT '税额',
    settlement_status TINYINT NOT NULL DEFAULT 0 COMMENT '结算状态：0-未结算，1-已结算',
    settlement_date DATETIME COMMENT '结算日期',
    invoice_no VARCHAR(100) COMMENT '发票号',
    remark TEXT COMMENT '备注',
    create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    create_by VARCHAR(50) COMMENT '创建人',
    FOREIGN KEY (booking_order_id) REFERENCES booking_order(id),
    INDEX idx_order_fee (booking_order_id, fee_type),
    INDEX idx_settlement (settlement_status, settlement_date)
) COMMENT '费用明细表';

-- 8. 单证表
CREATE TABLE document (
    id BIGINT PRIMARY KEY AUTO_INCREMENT COMMENT '主键ID',
    booking_order_id BIGINT NOT NULL COMMENT '订单ID',
    document_type VARCHAR(50) NOT NULL COMMENT '单证类型：BL-提单，CI-商业发票，PL-装箱单，CO-原产地证等',
    document_no VARCHAR(100) COMMENT '单证编号',
    document_name VARCHAR(200) NOT NULL COMMENT '单证名称',
    file_name VARCHAR(200) COMMENT '文件名',
    file_path VARCHAR(500) COMMENT '文件路径',
    file_size BIGINT COMMENT '文件大小(字节)',
    file_type VARCHAR(50) COMMENT '文件类型',
    issue_date DATETIME COMMENT '签发日期',
    expire_date DATETIME COMMENT '到期日期',
    original_copies INT DEFAULT 0 COMMENT '正本份数',
    copy_copies INT DEFAULT 0 COMMENT '副本份数',
    status TINYINT NOT NULL DEFAULT 1 COMMENT '状态：1-草稿，2-已签发，3-已交付',
    is_original TINYINT DEFAULT 0 COMMENT '是否正本：0-否，1-是',
    remark TEXT COMMENT '备注',
    create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    create_by VARCHAR(50) COMMENT '创建人',
    FOREIGN KEY (booking_order_id) REFERENCES booking_order(id),
    INDEX idx_order_doc (booking_order_id, document_type),
    INDEX idx_doc_no (document_no)
) COMMENT '单证表';

-- 9. 系统用户表
CREATE TABLE sys_user (
    id BIGINT PRIMARY KEY AUTO_INCREMENT COMMENT '主键ID',
    username VARCHAR(50) NOT NULL UNIQUE COMMENT '用户名',
    password VARCHAR(200) NOT NULL COMMENT '密码',
    real_name VARCHAR(100) NOT NULL COMMENT '真实姓名',
    email VARCHAR(100) COMMENT '邮箱',
    phone VARCHAR(50) COMMENT '手机号',
    department VARCHAR(100) COMMENT '部门',
    position VARCHAR(100) COMMENT '职位',
    role VARCHAR(50) NOT NULL DEFAULT 'user' COMMENT '角色：admin-管理员，sales-销售，operation-操作，finance-财务，user-普通用户',
    status TINYINT NOT NULL DEFAULT 1 COMMENT '状态：1-启用，0-禁用',
    last_login_time DATETIME COMMENT '最后登录时间',
    create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    create_by VARCHAR(50) COMMENT '创建人'
) COMMENT '系统用户表';

-- 10. 操作日志表
CREATE TABLE operation_log (
    id BIGINT PRIMARY KEY AUTO_INCREMENT COMMENT '主键ID',
    user_id BIGINT COMMENT '用户ID',
    username VARCHAR(50) COMMENT '用户名',
    operation VARCHAR(100) NOT NULL COMMENT '操作类型',
    method VARCHAR(200) COMMENT '操作方法',
    params TEXT COMMENT '请求参数',
    result TEXT COMMENT '操作结果',
    ip VARCHAR(50) COMMENT 'IP地址',
    location VARCHAR(200) COMMENT '地理位置',
    browser VARCHAR(100) COMMENT '浏览器',
    os VARCHAR(100) COMMENT '操作系统',
    status TINYINT NOT NULL DEFAULT 1 COMMENT '状态：1-成功，0-失败',
    error_msg TEXT COMMENT '错误信息',
    operation_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '操作时间',
    INDEX idx_user_time (user_id, operation_time),
    INDEX idx_operation_time (operation, operation_time)
) COMMENT '操作日志表';

-- 插入基础数据

-- 插入默认管理员用户
INSERT INTO sys_user (username, password, real_name, email, role, create_by) VALUES 
('admin', '$2a$10$N.zmdr9k7uOCQb376NoUnuTJ8iEw6Z2EM8aFgj9Bdd6HX2gGpyV8C', '系统管理员', 'admin@company.com', 'admin', 'system');

-- 插入常用港口信息
INSERT INTO port (port_code, port_name, port_name_en, country_code, country_name, city) VALUES
('CNSHA', '上海', 'Shanghai', 'CN', '中国', '上海'),
('CNSZX', '深圳', 'Shenzhen', 'CN', '中国', '深圳'),
('CNNGB', '宁波', 'Ningbo', 'CN', '中国', '宁波'),
('CNQIN', '青岛', 'Qingdao', 'CN', '中国', '青岛'),
('HKHKG', '香港', 'Hong Kong', 'HK', '香港', '香港'),
('SGSIN', '新加坡', 'Singapore', 'SG', '新加坡', '新加坡'),
('USLA', '洛杉矶', 'Los Angeles', 'US', '美国', '洛杉矶'),
('USNY', '纽约', 'New York', 'US', '美国', '纽约'),
('DEHAM', '汉堡', 'Hamburg', 'DE', '德国', '汉堡'),
('NLRTM', '鹿特丹', 'Rotterdam', 'NL', '荷兰', '鹿特丹');

-- 插入常用船公司信息
INSERT INTO carrier (carrier_code, carrier_name, carrier_name_en, carrier_type) VALUES
('MSK', '马士基', 'Maersk Line', 1),
('MSC', '地中海航运', 'Mediterranean Shipping Company', 1),
('CMA', '达飞轮船', 'CMA CGM', 1),
('COSCO', '中远海运', 'COSCO SHIPPING', 1),
('EVERGREEN', '长荣海运', 'Evergreen Line', 1),
('HAPAG', '赫伯罗特', 'Hapag-Lloyd', 1),
('ONE', '海洋联盟', 'Ocean Network Express', 1),
('YML', '阳明海运', 'Yang Ming Line', 1); 