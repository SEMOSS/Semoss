/*******************************************************************************
 * Copyright 2015 Defense Health Agency (DHA)
 *
 * If your use of this software does not include any GPLv2 components:
 * 	Licensed under the Apache License, Version 2.0 (the "License");
 * 	you may not use this file except in compliance with the License.
 * 	You may obtain a copy of the License at
 *
 * 	  http://www.apache.org/licenses/LICENSE-2.0
 *
 * 	Unless required by applicable law or agreed to in writing, software
 * 	distributed under the License is distributed on an "AS IS" BASIS,
 * 	WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * 	See the License for the specific language governing permissions and
 * 	limitations under the License.
 * ----------------------------------------------------------------------------
 * If your use of this software includes any GPLv2 components:
 * 	This program is free software; you can redistribute it and/or
 * 	modify it under the terms of the GNU General Public License
 * 	as published by the Free Software Foundation; either version 2
 * 	of the License, or (at your option) any later version.
 *
 * 	This program is distributed in the hope that it will be useful,
 * 	but WITHOUT ANY WARRANTY; without even the implied warranty of
 * 	MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * 	GNU General Public License for more details.
 *******************************************************************************/
package prerna.auth.access;

import prerna.engine.api.IEngine;

/**
 * Who a permission batch changes the access of: a person, a team, or a grantee,
 * the app, agent or engine that an engine or a project gives a permission to.
 * On a model it is also the model's public use or its total.
 */
public class PermissionSubject {

	/**
	 * The type of a {@link SubjectCategory#GRANTEE} subject that is an app or an
	 * agent: the catalog type of a project
	 */
	public static final String PROJECT_TYPE = IEngine.CATALOG_TYPE.PROJECT.name();

	/**
	 * The categories of subject: a person, a team, a model's public use or total,
	 * or a grantee, which is an app, agent or engine given a permission
	 */
	public enum SubjectCategory {
		USER, TEAM,
		/**
		 * A model's public use, whose usage limit a batch can change. Like
		 * {@link #MODEL}, it has no id or type, takes only a {@code CHANGE} on a model
		 * engine, by its owners or in admin mode, and its grant carries only a
		 * {@code usageLimit}, with no level or end date.
		 */
		PUBLIC,
		/**
		 * A model's total, for everyone together, whose usage limit a batch can change,
		 * with the same rules as {@link #PUBLIC}
		 */
		MODEL,
		/**
		 * An app, an agent or an engine that an engine or a project gives a permission
		 * to: the access the app's custom reactors, the agent's runs or the engine's
		 * own code have to that engine or project, whoever runs them. Its id is the
		 * app's, agent's or engine's id and its type is the catalog type,
		 * {@link PermissionSubject#PROJECT_TYPE} for an app or an agent. It takes a
		 * level of {@code READ_ONLY} or {@code EDIT} with an end date, and only the
		 * owners of the engine or project, or admin mode, change it.
		 */
		GRANTEE
	}

	/** What the subject is */
	private SubjectCategory category;
	private String id;
	/**
	 * The user's login type, the group's type, or a grantee's catalog type
	 */
	private String type;

	/**
	 * Creates an empty subject, for Gson to fill in from a batch sent as JSON.
	 */
	public PermissionSubject() {

	}

	/**
	 * Creates a subject from its category, its id and its type.
	 *
	 * @param category a person, a team, a model's public use or total, or a grantee
	 * @param id       the user, group or grantee id
	 * @param type     the user's login type, the group's type, or the grantee's
	 *                 catalog type
	 */
	public PermissionSubject(SubjectCategory category, String id, String type) {
		this.category = category;
		this.id = id;
		this.type = type;
	}

	/**
	 * Builds the subject for one person.
	 *
	 * @param id   the person's user id
	 * @param type the person's login type, such as {@code NATIVE}; null on a
	 *             project, an engine or an insight takes the type of the id's sole
	 *             login
	 * @return the person
	 */
	public static PermissionSubject ofUser(String id, String type) {
		return new PermissionSubject(SubjectCategory.USER, id, type);
	}

	/**
	 * Builds the subject for a group, by its id and its type.
	 *
	 * @param id   the group id
	 * @param type the group's type, such as {@code CUSTOM}
	 * @return the group
	 */
	public static PermissionSubject ofTeam(String id, String type) {
		return new PermissionSubject(SubjectCategory.TEAM, id, type);
	}

	/**
	 * Builds the subject for a grantee: an app, agent or engine given a permission
	 * on an engine or a project.
	 *
	 * @param id   the app's, agent's or engine's id
	 * @param type its catalog type, {@link #PROJECT_TYPE} for an app or an agent
	 * @return the grantee
	 */
	public static PermissionSubject ofGrantee(String id, String type) {
		return new PermissionSubject(SubjectCategory.GRANTEE, id, type);
	}

	/**
	 * What the subject is: a person, a team, a model's public use or total, or a
	 * grantee.
	 *
	 * @return the subject's category
	 */
	public SubjectCategory getCategory() {
		return category;
	}

	/**
	 * The subject's id: a person's user id, a team's id, or an app's, agent's or
	 * engine's id.
	 *
	 * @return the id, or null for a model's public use or total
	 */
	public String getId() {
		return id;
	}

	/**
	 * What kind of login, team or grantee the id belongs to, since an id alone can
	 * be several.
	 *
	 * @return the login type, the team's type or the grantee's catalog type; null
	 *         when it is not given
	 */
	public String getType() {
		return type;
	}

	/**
	 * Describes the subject as its category and id, or as public use or the model's
	 * total. A project is called an app, as the access screens call it.
	 *
	 * @return the subject in words, for messages, such as "user jdoe"
	 */
	public String describe() {
		switch (category) {
		case TEAM:
			return "team " + id;
		case PUBLIC:
			return "public use";
		case MODEL:
			return "the model's total";
		case GRANTEE:
			return (PROJECT_TYPE.equals(type) ? "app " : "engine ") + id;
		default:
			return "user " + id;
		}
	}
}
