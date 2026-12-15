/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import { createRelationshipGraphData } from '../relationshipLineageData';

describe('createRelationshipGraphData', () => {
	it('returns empty graph when relationshipAttributes is missing', () => {
		expect(createRelationshipGraphData({ typeName: 'hive_table' })).toEqual({
			nodes: {},
			links: [],
		});
	});

	it('returns empty graph when relationshipAttributes is null', () => {
		expect(
			createRelationshipGraphData({
				typeName: 'hive_table',
				relationshipAttributes: null,
			})
		).toEqual({ nodes: {}, links: [] });
	});

	it('skips empty relationship attribute values', () => {
		const result = createRelationshipGraphData({
			typeName: 'hive_table',
			guid: 'g1',
			relationshipAttributes: {
				input: null,
				output: [],
				processes: [{ guid: 'p1', entityStatus: 'ACTIVE' }],
			},
		});

		expect(result.links).toHaveLength(1);
		expect(result.links[0].value).toEqual([
			{ guid: 'p1', entityStatus: 'ACTIVE' },
		]);
		expect(result.nodes.hive_table?.name).toBe('hive_table');
		expect(result.nodes.processes?.name).toBe('processes');
	});

	it('reuses the same source node for multiple links', () => {
		const result = createRelationshipGraphData({
			typeName: 'T',
			relationshipAttributes: {
				a: { x: 1 },
				b: { x: 2 },
			},
		});

		expect(result.links).toHaveLength(2);
		expect(result.nodes.T).toBeDefined();
		expect(result.links[0].source).toBe(result.links[1].source);
	});

	it('handles missing typeName as empty string key', () => {
		const result = createRelationshipGraphData({
			relationshipAttributes: { rel: { guid: 'r1' } },
		});

		expect(result.nodes['']?.name).toBe('');
		expect(result.links[0].target).toEqual(result.nodes.rel);
	});
});