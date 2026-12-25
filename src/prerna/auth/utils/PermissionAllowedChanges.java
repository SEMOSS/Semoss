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
package prerna.auth.utils;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import prerna.auth.access.PermissionProblem;

/**
 * The permission changes a user may make on one target, worked out once for
 * each batch: what their own permissions allow, or everything in admin mode.
 * Outside admin mode, being an admin gives nothing extra.
 * {@code getPermissions} returns it as {@code allowedPermissionChanges}. Only
 * {@link PermissionBatchUtils} works it out, in
 * {@code readPermissionAllowedChanges}.
 */
final class PermissionAllowedChanges {

	/**
	 * Whether the user can change people's access, or a team's members or managers
	 */
	private boolean canChangePeople;
	/** Whether the user owns the target, so can give or change Author access */
	private boolean isOwner;
	/** Whether the user can change which teams have access */
	private boolean canChangeTeams;
	/** Whether only admins can give people access to the target */
	private boolean addsAreAdminOnly;
	/** Why the user cannot change people, for a change that needs it */
	private String peopleReason;
	/**
	 * The type of problem when the user cannot change people: no permission, or a
	 * team that is not a custom team
	 */
	private PermissionProblem.ErrorCode peopleCode = PermissionProblem.ErrorCode.NO_PERMISSION;
	/** Why the user cannot change which teams have access */
	private String teamsReason;
	/**
	 * Whether the user can change which apps and engines have access to an engine,
	 * for an app's custom reactors or another engine's own code to use: only its
	 * owners can, and anyone in admin mode
	 */
	private boolean canChangeGrantees;
	/** Why the user cannot change which apps and engines have access */
	private String granteesReason;
	/**
	 * The access levels whose usage limits the user may change on a model, by name:
	 * every level for owners, none for anyone else, since only owners set usage
	 * limits. Letting editors set the limits of Read-Only and Editor people would
	 * let an editor demote another editor, set their limit, and promote them back,
	 * so editors set none.
	 */
	private List<String> limitLevels = new ArrayList<>();
	/**
	 * Whether the user may set any usage limit on a model: a person's, a team's,
	 * the public use limit and the total. Only its owners may, and anyone in admin
	 * mode. Anyone else may still save a change that leaves a limit as it is, such
	 * as an editor's change of level.
	 */
	private boolean canChangeModelLimits;
	/** Why the user cannot change a model's public use limit and total */
	private String modelLimitsReason;

	/**
	 * Whether the user can change people's access, or a team's members or managers.
	 *
	 * @return whether they can
	 */
	boolean canChangePeople() {
		return canChangePeople;
	}

	/**
	 * Sets whether the user can change people's access, or a team's members or
	 * managers.
	 *
	 * @param canChangePeople whether they can
	 */
	void setCanChangePeople(boolean canChangePeople) {
		this.canChangePeople = canChangePeople;
	}

	/**
	 * Whether the user owns the target, so can give or change Author access.
	 *
	 * @return whether they are an owner now
	 */
	boolean isOwner() {
		return isOwner;
	}

	/**
	 * Sets whether the user owns the target.
	 *
	 * @param isOwner whether they are an owner now
	 */
	void setOwner(boolean isOwner) {
		this.isOwner = isOwner;
	}

	/**
	 * Whether the user can change which teams have access.
	 *
	 * @return whether they can
	 */
	boolean canChangeTeams() {
		return canChangeTeams;
	}

	/**
	 * Sets whether the user can change which teams have access.
	 *
	 * @param canChangeTeams whether they can
	 */
	void setCanChangeTeams(boolean canChangeTeams) {
		this.canChangeTeams = canChangeTeams;
	}

	/**
	 * Whether a setting leaves giving people access to the target to admins.
	 *
	 * @return whether only admins can
	 */
	boolean addsAreAdminOnly() {
		return addsAreAdminOnly;
	}

	/**
	 * Sets whether only admins can give people access to the target.
	 *
	 * @param addsAreAdminOnly whether only admins can
	 */
	void setAddsAreAdminOnly(boolean addsAreAdminOnly) {
		this.addsAreAdminOnly = addsAreAdminOnly;
	}

	/**
	 * What to say on a change of a person's access the user may not make.
	 *
	 * @return why the user cannot change people
	 */
	String getPeopleReason() {
		return peopleReason;
	}

	/**
	 * Sets what to say on a change of a person's access the user may not make.
	 *
	 * @param peopleReason why the user cannot change people
	 */
	void setPeopleReason(String peopleReason) {
		this.peopleReason = peopleReason;
	}

	/**
	 * The type of problem that goes with {@link #getPeopleReason()}.
	 *
	 * @return no permission, or an invalid target for a team that is not a custom
	 *         team
	 */
	PermissionProblem.ErrorCode getPeopleCode() {
		return peopleCode;
	}

	/**
	 * Sets the type of problem that goes with {@link #getPeopleReason()}.
	 *
	 * @param peopleCode no permission, or an invalid target for a team that is not
	 *                   a custom team
	 */
	void setPeopleCode(PermissionProblem.ErrorCode peopleCode) {
		this.peopleCode = peopleCode;
	}

	/**
	 * What to say on a change of a team's access the user may not make.
	 *
	 * @return why the user cannot change which teams have access
	 */
	String getTeamsReason() {
		return teamsReason;
	}

	/**
	 * Sets what to say on a change of a team's access the user may not make.
	 *
	 * @param teamsReason why the user cannot change which teams have access
	 */
	void setTeamsReason(String teamsReason) {
		this.teamsReason = teamsReason;
	}

	/**
	 * Whether the user can change which apps, agents and engines the target gives a
	 * permission to.
	 *
	 * @return whether they can
	 */
	boolean canChangeGrantees() {
		return canChangeGrantees;
	}

	/**
	 * Sets whether the user can change which apps, agents and engines the target
	 * gives a permission to.
	 *
	 * @param canChangeGrantees whether they can
	 */
	void setCanChangeGrantees(boolean canChangeGrantees) {
		this.canChangeGrantees = canChangeGrantees;
	}

	/**
	 * What to say on a change of an app's, agent's or engine's permission the user
	 * may not make.
	 *
	 * @return why the user cannot change them
	 */
	String getGranteesReason() {
		return granteesReason;
	}

	/**
	 * Sets what to say on a change of an app's, agent's or engine's permission the
	 * user may not make.
	 *
	 * @param granteesReason why the user cannot change them
	 */
	void setGranteesReason(String granteesReason) {
		this.granteesReason = granteesReason;
	}

	/**
	 * The levels whose usage limits the user may change on a model: every level for
	 * owners, none for anyone else. The list cannot be modified.
	 *
	 * @return the access levels whose usage limits the user may change, by name
	 */
	List<String> getLimitLevels() {
		return Collections.unmodifiableList(limitLevels);
	}

	/**
	 * Sets the levels whose usage limits the user may change on a model. The list
	 * is copied.
	 *
	 * @param limitLevels the access levels, by name, or null for none
	 */
	void setLimitLevels(List<String> limitLevels) {
		this.limitLevels = limitLevels == null ? new ArrayList<>() : new ArrayList<>(limitLevels);
	}

	/**
	 * Whether the user may set any usage limit on a model: a person's, a team's,
	 * the public use limit and the total.
	 *
	 * @return whether they may
	 */
	boolean canChangeModelLimits() {
		return canChangeModelLimits;
	}

	/**
	 * Sets whether the user may set any usage limit on a model.
	 *
	 * @param canChangeModelLimits whether they may
	 */
	void setCanChangeModelLimits(boolean canChangeModelLimits) {
		this.canChangeModelLimits = canChangeModelLimits;
	}

	/**
	 * What to say on a change of a model's public use limit or total the user may
	 * not make.
	 *
	 * @return why the user cannot change them
	 */
	String getModelLimitsReason() {
		return modelLimitsReason;
	}

	/**
	 * Sets what to say on a change of a model's public use limit or total the user
	 * may not make.
	 *
	 * @param modelLimitsReason why the user cannot change them
	 */
	void setModelLimitsReason(String modelLimitsReason) {
		this.modelLimitsReason = modelLimitsReason;
	}
}
