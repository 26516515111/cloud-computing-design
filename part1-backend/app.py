"""
Flask 后端 API - 云计算课程设计
功能：提供 RESTful API，与 Redis 交互存储数据
"""

import os
import json
import time
from datetime import datetime
from flask import Flask, jsonify, request
import redis

app = Flask(__name__)

# Redis 连接配置
REDIS_HOST = os.environ.get('REDIS_HOST', 'redis-service')
REDIS_PORT = int(os.environ.get('REDIS_PORT', 6379))

# 初始化 Redis 连接
def get_redis_client():
    """获取 Redis 客户端连接"""
    return redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        decode_responses=True,
        socket_connect_timeout=5,
        retry_on_timeout=True
    )

@app.route('/api/ping', methods=['GET'])
def ping():
    """健康检查接口"""
    return jsonify({
        'status': 'ok',
        'timestamp': datetime.now().isoformat(),
        'service': 'cloud-computing-backend'
    })

@app.route('/api/info', methods=['GET'])
def info():
    """服务信息接口"""
    return jsonify({
        'service': 'Cloud Computing Course Design',
        'version': '1.0.0',
        'author': os.environ.get('AUTHOR', 'Student'),
        'student_id': os.environ.get('STUDENT_ID', 'N/A')
    })

@app.route('/api/keys', methods=['GET'])
def get_keys():
    """获取所有存储的键"""
    try:
        client = get_redis_client()
        keys = client.keys('*')
        return jsonify({
            'status': 'success',
            'count': len(keys),
            'keys': keys
        })
    except redis.ConnectionError:
        return jsonify({
            'status': 'error',
            'message': 'Redis connection failed'
        }), 503

@app.route('/api/get/<key>', methods=['GET'])
def get_value(key):
    """获取指定键的值"""
    try:
        client = get_redis_client()
        value = client.get(key)
        if value is None:
            return jsonify({
                'status': 'not_found',
                'key': key
            }), 404
        return jsonify({
            'status': 'success',
            'key': key,
            'value': value
        })
    except redis.ConnectionError:
        return jsonify({
            'status': 'error',
            'message': 'Redis connection failed'
        }), 503

@app.route('/api/set', methods=['POST'])
def set_value():
    """设置键值对"""
    try:
        data = request.get_json()
        if not data or 'key' not in data or 'value' not in data:
            return jsonify({
                'status': 'error',
                'message': 'Missing key or value'
            }), 400

        client = get_redis_client()
        key = data['key']
        value = data['value']
        expire = data.get('expire')

        if expire:
            client.setex(key, int(expire), value)
        else:
            client.set(key, value)

        return jsonify({
            'status': 'success',
            'key': key,
            'value': value
        })
    except redis.ConnectionError:
        return jsonify({
            'status': 'error',
            'message': 'Redis connection failed'
        }), 503

@app.route('/api/delete/<key>', methods=['DELETE'])
def delete_value(key):
    """删除指定键"""
    try:
        client = get_redis_client()
        result = client.delete(key)
        if result == 0:
            return jsonify({
                'status': 'not_found',
                'key': key
            }), 404
        return jsonify({
            'status': 'success',
            'key': key,
            'deleted': True
        })
    except redis.ConnectionError:
        return jsonify({
            'status': 'error',
            'message': 'Redis connection failed'
        }), 503

@app.route('/api/stats', methods=['GET'])
def get_stats():
    """获取 Redis 统计信息"""
    try:
        client = get_redis_client()
        info = client.info()
        return jsonify({
            'status': 'success',
            'redis_version': info.get('redis_version'),
            'connected_clients': info.get('connected_clients'),
            'used_memory_human': info.get('used_memory_human'),
            'total_commands_processed': info.get('total_commands_processed')
        })
    except redis.ConnectionError:
        return jsonify({
            'status': 'error',
            'message': 'Redis connection failed'
        }), 503

if __name__ == '__main__':
    port = int(os.environ.get('PORT', 5000))
    app.run(host='0.0.0.0', port=port, debug=False)
