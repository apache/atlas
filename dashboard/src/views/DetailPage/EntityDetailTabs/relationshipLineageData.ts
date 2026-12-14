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

import { isEmpty } from "@utils/Utils";

export interface RelationshipGraphNode {
	name: string;
	value: unknown;
	radius?: number;
	id?: string;
	x?: number;
	y?: number;
	fx?: number | null;
	fy?: number | null;
}

export interface RelationshipGraphLink {
	source: RelationshipGraphNode | string;
	target: RelationshipGraphNode | string;
	value: unknown;
}

export interface RelationshipGraphData {
	nodes: Record<string, RelationshipGraphNode>;
	links: RelationshipGraphLink[];
}

/** Builds force-graph nodes/links from entity relationshipAttributes (unit-testable). */
export const createRelationshipGraphData = (
	entityData: Record<string, unknown>
): RelationshipGraphData => {
	const links: RelationshipGraphLink[] = [];
	const nodes: Record<string, RelationshipGraphNode> = {};
	const relationshipAttributes = entityData?.relationshipAttributes as
		| Record<string, unknown>
		| undefined;
	const entityTypeName = String(entityData.typeName ?? "");

	if (!relationshipAttributes) {
		return { nodes, links };
	}

	for (const key of Object.keys(relationshipAttributes)) {
		if (isEmpty(relationshipAttributes[key])) {
			continue;
		}
		links.push({
			source:
				nodes[entityTypeName] ||
				(nodes[entityTypeName] = Object.assign(
					{ name: entityTypeName },
					{ value: entityData }
				)),
			target:
				nodes[key] ||
				(nodes[key] = Object.assign(
					{ name: key },
					{ value: relationshipAttributes[key] }
				)),
			value: relationshipAttributes[key]
		});
	}

	return { nodes, links };
};